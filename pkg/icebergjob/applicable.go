package icebergjob

import (
	"cmp"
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
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"
	"gocloud.dev/blob"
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
// means that the object does not exist. False also stands for "cannot tell".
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
	listed, listErr := isListed(ctx, fsys, path)
	if errors.Is(listErr, errNotS3) {
		return notFound
	}
	if listErr != nil {
		slog.Warn("cannot tell whether a file is gone", "path", path, "err", err, "listing", listErr)
	}
	return listErr == nil && !listed
}

// errNotS3 says that an IO is not on S3, and that the path is not an S3 one.
var errNotS3 = errors.New("icebergjob: not an S3 object")

// s3Schemes are the schemes that iceberg-go opens with the AWS SDK, and the only
// ones that such an IO takes.
var s3Schemes = []string{"s3", "s3a", "s3n", "oss"}

// s3Object is the only place that resolves a path to an S3 object. It returns
// the client of fsys, with its endpoint and credentials, and the bucket and the
// key that fsys itself uses for path, however that is spelled. It sends nothing.
//
// The bucket is always the one that fsys was opened on. errNotS3 means another
// storage. Any other error means "cannot tell", and nothing may be asked or
// deleted: path is in another bucket, has no key or one that gocloud writes in
// another way, or is an S3 path of an IO that is not iceberg-go's.
func s3Object(ctx context.Context, fsys iceio.IO, path string) (client *s3.Client, bucket, key string, err error) {
	return s3ObjectIn(ctx, fsys, "", path)
}

// s3ObjectIn is s3Object for a caller that has the bucket from an earlier call
// with the same fsys. Without it, "", it looks the bucket up.
func s3ObjectIn(ctx context.Context, fsys iceio.IO, known, path string) (client *s3.Client, bucket, key string, err error) {
	blobs, ok := fsys.(*blobfs.FileIO)
	if !ok || !blobs.As(&client) {
		if scheme, _, _ := strings.Cut(path, "://"); slices.Contains(s3Schemes, scheme) {
			return nil, "", "", fmt.Errorf("icebergjob: %T is not an S3 IO for %q", fsys, path)
		}
		return nil, "", "", errNotS3
	}
	if bucket = known; bucket == "" {
		if bucket, _, err = s3Request(ctx, blobs, "key"); err != nil {
			return nil, "", "", err
		}
	}
	// The extractor of iceberg-go's S3 IO. It refuses another bucket.
	location, err := blobfs.DefaultObjectLocationExtractor(bucket, s3Schemes...)(path)
	if err != nil {
		return nil, "", "", fmt.Errorf("icebergjob: no S3 object: %w", err)
	}
	key = location.Key()
	if _, sent, err := s3Request(ctx, blobs, key); err != nil {
		return nil, "", "", err
	} else if sent != key {
		return nil, "", "", fmt.Errorf("icebergjob: the object of %q has another name: %q", path, sent)
	}
	return client, bucket, key, nil
}

// objectNames returns a function that names the object at a path of fsys, to tell
// whether two paths are the same file. On S3 the name is the key of s3Object,
// the same for every spelling that fsys takes, and an error means "cannot tell".
// Elsewhere it is the path as it is. The function is not for concurrent use.
func objectNames(ctx context.Context, fsys iceio.IO) func(path string) (string, error) {
	var bucket string
	return func(path string) (string, error) {
		_, b, key, err := s3ObjectIn(ctx, fsys, bucket, path)
		if errors.Is(err, errNotS3) {
			return path, nil
		}
		if err == nil {
			bucket = b
		}
		return key, err
	}
}

// s3Request returns the bucket and the key that blobs asks S3 for to read key. It
// takes them from the request and stops that before it is sent: gocloud has no
// other way to get the name of an open bucket.
func s3Request(ctx context.Context, blobs *blobfs.FileIO, key string) (bucket, sent string, err error) {
	var in *s3.GetObjectInput
	stop := errors.New("not sent")
	r, err := blobs.NewRangeReader(ctx, key, 0, 1, &blob.ReaderOptions{BeforeRead: func(as func(any) bool) error {
		as(&in)
		return stop
	}})
	if err == nil {
		r.Close()
	}
	if in == nil || aws.ToString(in.Bucket) == "" {
		return "", "", fmt.Errorf("icebergjob: cannot tell the bucket of the S3 IO: %w", cmp.Or(err, stop))
	}
	return *in.Bucket, aws.ToString(in.Key), nil
}

// maxListPages is far more than a listing of one key needs: that key comes first.
const maxListPages = 100

// isListed is the only proof that an S3 object is absent: false without an error
// means that a listing of its key in the bucket of fsys was read to its end and
// does not have it. An error means "cannot tell". The whole key is the prefix,
// which the policy of vended credentials allows.
//
// It asks the S3 client itself, as gocloud's listing ends at a page that is
// truncated but names no next one. And the client makes an empty listing of an
// answer without a body, so every page must say what it lists, and have nothing
// that was not asked for.
func isListed(ctx context.Context, fsys iceio.IO, path string) (bool, error) {
	client, bucket, key, err := s3Object(ctx, fsys, path)
	if err != nil {
		return false, err
	}
	in := &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &key}
	seen := map[string]bool{"": true}
	for range maxListPages {
		page, err := client.ListObjectsV2(ctx, in)
		if err != nil {
			return false, err
		}
		if slices.ContainsFunc(page.Contents, func(o types.Object) bool { return aws.ToString(o.Key) == key }) {
			return true, nil
		}
		if !isPageOf(page, bucket, key, aws.ToString(in.ContinuationToken)) {
			return false, fmt.Errorf("icebergjob: the answer is not a listing of %s", path)
		}
		next := aws.ToString(page.NextContinuationToken)
		if *page.IsTruncated != (next != "") {
			return false, fmt.Errorf("icebergjob: the listing of %s is broken off", path)
		}
		if next == "" {
			return false, nil
		}
		if seen[next] {
			return false, fmt.Errorf("icebergjob: the listing of %s goes in a circle", path)
		}
		seen[next] = true
		in.ContinuationToken = &next
	}
	return false, fmt.Errorf("icebergjob: the listing of %s has more than %d pages", path, maxListPages)
}

// isPageOf reports whether page is the one that was asked for with token, "" for
// the first, of a listing of bucket with only the prefix key. S3 repeats the token
// of the request: a page with another one, or a first page with any, leaves out
// the keys before it. Name, Prefix, KeyCount and IsTruncated must be there. MaxKeys need
// not, but a listing of at most 0 keys is empty and complete whatever there is.
// The others are echoes of parameters that were not sent.
func isPageOf(page *s3.ListObjectsV2Output, bucket, key, token string) bool {
	return aws.ToString(page.Name) == bucket && aws.ToString(page.Prefix) == key && page.IsTruncated != nil &&
		aws.ToString(page.ContinuationToken) == token &&
		page.KeyCount != nil && int(*page.KeyCount) == len(page.Contents) &&
		(page.MaxKeys == nil || *page.MaxKeys > 0) &&
		len(page.CommonPrefixes) == 0 && aws.ToString(page.Delimiter) == "" &&
		aws.ToString(page.StartAfter) == "" && page.EncodingType == "" &&
		!slices.ContainsFunc(page.Contents, func(o types.Object) bool { return !strings.HasPrefix(aws.ToString(o.Key), key) })
}

// removeFile is the only place that deletes a file. Without an error the file at
// path is gone. On S3 it deletes exactly the key of path, in the bucket of fsys,
// and nothing when that cannot be told (s3Object). It does not use the IO there,
// which after any answer that it takes for "not found" (see isGone) deletes
// path + "/" and reports success.
func removeFile(ctx context.Context, fsys iceio.IO, path string) error {
	client, bucket, key, err := s3Object(ctx, fsys, path)
	switch {
	case err == nil:
		_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key})
	case errors.Is(err, errNotS3):
		err = fsys.Remove(path)
	default:
		return err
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
