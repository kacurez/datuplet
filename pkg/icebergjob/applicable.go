package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"
	"gocloud.dev/gcerrors"
)

// errNotApplicable marks an error that says that the files of a commit do not
// fit the table as it is now. It adds nothing to the error's text.
var errNotApplicable = errors.New("icebergjob: the files cannot be committed to the table")

type notApplicableError struct{ error }

func (e notApplicableError) Unwrap() []error { return []error{e.error, errNotApplicable} }

func notApplicable(format string, args ...any) error {
	return notApplicableError{fmt.Errorf(format, args...)}
}

// IsNotApplicable reports whether err, of CommitTableFiles, says that the same
// files cannot be committed to the table however often it is tried: the table is
// gone or another one, its layout or schema does not take them, or one of them
// is gone. Any other error can be a passing one.
func IsNotApplicable(err error) bool {
	for _, target := range []error{errNotApplicable, iceberg.ErrInvalidSchema, iceberg.ErrType, iceberg.ErrResolve} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// pinnedCatalog loads tables only while they have the UUID.
type pinnedCatalog struct {
	catalog.Catalog
	uuid uuid.UUID
}

// PinTable returns cat for the commit of files that were written for the table
// with the UUID id: a table recreated under the name does not take them.
func PinTable(cat catalog.Catalog, id uuid.UUID) catalog.Catalog {
	return &pinnedCatalog{Catalog: cat, uuid: id}
}

func (c *pinnedCatalog) LoadTable(ctx context.Context, ident icebergtable.Identifier) (*icebergtable.Table, error) {
	tbl, err := c.Catalog.LoadTable(ctx, ident)
	if errors.Is(err, catalog.ErrNoSuchTable) || errors.Is(err, catalog.ErrNoSuchNamespace) {
		if what := c.dropped(ctx, ident); what != "" {
			return nil, notApplicable("%s: %w", what, err)
		}
	}
	if err != nil {
		return nil, err
	}
	if got := tbl.Metadata().TableUUID(); got != c.uuid {
		return nil, notApplicable("table %v was dropped and created again: its UUID is %s, the files were written for %s", ident, got, c.uuid)
	}
	return tbl, nil
}

// dropped says what was dropped when the catalog has no table ident, and "" when
// that is not certain: without grants, as after a cancel, Lakekeeper answers as
// if nothing existed. A namespace that can be seen says that only the table is
// gone, a warehouse that can still be listed that the namespace is too.
func (c *pinnedCatalog) dropped(ctx context.Context, ident icebergtable.Identifier) string {
	ns := catalog.NamespaceFromIdent(ident)
	exists, err := c.Catalog.CheckNamespaceExists(ctx, ns)
	if err != nil {
		return ""
	}
	if exists {
		return fmt.Sprintf("table %v was dropped", ident)
	}
	namespaces, err := c.Catalog.ListNamespaces(ctx, nil)
	if err != nil || slices.ContainsFunc(namespaces, func(n icebergtable.Identifier) bool { return slices.Equal(n, ns) }) {
		return ""
	}
	return fmt.Sprintf("table %v was dropped with its namespace", ident)
}

// missingFile returns an error that names a data file that is gone when err
// says that something was not found, or that access was denied, and one of paths
// is gone, else err.
func missingFile(ctx context.Context, tbl *icebergtable.Table, paths []string, err error) error {
	denied := isDeniedErr(err)
	if !denied && !isNotFoundErr(err) {
		return err
	}
	fsys, fsErr := tbl.FS(ctx)
	if fsErr != nil {
		return err
	}
	for _, path := range paths {
		f, openErr := fsys.Open(path)
		if openErr == nil {
			f.Close()
		} else if isGone(ctx, fsys, path, openErr) {
			return notApplicable("data file %s is gone: %w", path, err)
		} else if denied && isDeniedErr(openErr) || isNotFoundErr(openErr) {
			return err // a file that is there, or may be: something else is the problem
		}
	}
	return err
}

// isGone reports whether err, of an operation of fsys on the object at path,
// means that the object does not exist.
//
// For S3 the answer of the IO is only a reason to look (isListed). S3 can answer
// 403 instead of 404 to credentials that may not list the whole bucket, as vended
// ones may not: AWS documents it, RustFS does it. And "not found" can be any
// failed request: gocloud takes an error with "301" somewhere in its text, such
// as the request id, for a missing bucket. Other storages are taken at their
// typed word, where a denied access proves nothing.
//
// This assumes that a listing that starts after an object was written has it
// (strong read-after-write consistency of LIST), which docs/warehouse-setup.md
// requires of the store. With delayed listings a file that was just uploaded and
// cannot be read for another reason would be taken for a lost one, and the
// verdict is final: the gateway blocks the commit. Asking again at once would not
// help, as it can get the same stale listing.
func isGone(ctx context.Context, fsys iceio.IO, path string, err error) bool {
	notFound := isNotFoundErr(err)
	if !notFound && !isDeniedErr(err) {
		return false
	}
	if !isS3(path) {
		return notFound
	}
	exists, listErr := isListed(ctx, fsys, path)
	if listErr != nil {
		slog.Warn("cannot tell whether a file is gone", "path", path, "err", err, "listing", listErr)
	}
	return listErr == nil && !exists
}

// isS3 reports whether path is on S3: one of the schemes that iceberg-go opens
// with the AWS SDK.
func isS3(path string) bool {
	scheme, _, _ := strings.Cut(path, "://")
	return slices.Contains([]string{"s3", "s3a", "s3n", "oss"}, scheme)
}

// s3Object returns the S3 client of fsys, with its endpoint and credentials, and
// the bucket and key of path.
func s3Object(fsys iceio.IO, path string) (client *s3.Client, bucket, key string, err error) {
	_, rest, _ := strings.Cut(path, "://")
	bucket, key, _ = strings.Cut(rest, "/")
	// gocloud writes control characters and the slash of "../" in another way.
	escaped := strings.Contains(key, "../") || strings.ContainsFunc(key, func(r rune) bool { return r < ' ' })
	blobs, ok := fsys.(*blobfs.FileIO)
	if !ok || !blobs.As(&client) || bucket == "" || key == "" || escaped {
		return nil, "", "", fmt.Errorf("icebergjob: %T has no S3 object %q", fsys, path)
	}
	return client, bucket, key, nil
}

// isListed reports whether a listing has the S3 object at path. The whole key is
// the prefix, which the policy of vended credentials allows. Without an error the
// listing was read to its end, or to the object.
//
// It asks the S3 client itself, as gocloud's listing ends at a page that is
// truncated but names no next one. And the client makes an empty listing of an
// answer without a body, so every page must say what it lists.
func isListed(ctx context.Context, fsys iceio.IO, path string) (bool, error) {
	client, bucket, key, err := s3Object(fsys, path)
	if err != nil {
		return false, err
	}
	in := &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &key}
	for {
		page, err := client.ListObjectsV2(ctx, in)
		if err != nil {
			return false, err
		}
		for _, obj := range page.Contents {
			if aws.ToString(obj.Key) == key {
				return true, nil
			}
		}
		next := aws.ToString(page.NextContinuationToken)
		switch {
		case aws.ToString(page.Name) != bucket, aws.ToString(page.Prefix) != key,
			page.KeyCount == nil, int(*page.KeyCount) != len(page.Contents), page.IsTruncated == nil:
			return false, fmt.Errorf("icebergjob: the answer is not a listing of %s", path)
		case *page.IsTruncated != (next != ""), next != "" && next == aws.ToString(in.ContinuationToken):
			return false, fmt.Errorf("icebergjob: the listing of %s is broken off", path)
		case next == "":
			return false, nil
		}
		in.ContinuationToken = &next
	}
}

// removeFile deletes the file at path, if it is there. On S3 it does not use the
// IO, which after any answer that it takes for "not found" (see isGone) deletes
// path + "/" and reports success.
func removeFile(ctx context.Context, fsys iceio.IO, path string) error {
	var err error
	if isS3(path) {
		var client *s3.Client
		var bucket, key string
		if client, bucket, key, err = s3Object(fsys, path); err == nil {
			_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key})
		}
	} else {
		err = fsys.Remove(path)
	}
	if err != nil && isGone(ctx, fsys, path, err) {
		return nil
	}
	return err
}

// isDeniedErr reports whether err is a storage's typed answer that access is
// denied. It does not say whether the object exists.
func isDeniedErr(err error) bool {
	var api smithy.APIError
	return gcerrors.Code(err) == gcerrors.PermissionDenied ||
		errors.As(err, &api) && (api.ErrorCode() == "AccessDenied" || api.ErrorCode() == "Forbidden")
}

// isNotFoundErr reports whether err is a storage's typed answer that an object
// does not exist. iceberg-go's IO returns fs.ErrNotExist for it, datupleticeio's
// GCS one a gocloud error, the AWS SDK its own. Words in the text of an error do
// not count.
func isNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	if isNotFound(err) {
		return true
	}
	var api interface{ ErrorCode() string }
	if errors.As(err, &api) {
		return api.ErrorCode() == "NoSuchKey" || api.ErrorCode() == "NotFound"
	}
	var answer interface{ HTTPStatusCode() int }
	return errors.As(err, &answer) && answer.HTTPStatusCode() == http.StatusNotFound
}
