package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	icebergtable "github.com/apache/iceberg-go/table"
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
		} else if denied && isDeniedErr(openErr) {
			return err // a file that is there, or may be: permissions are the problem
		}
	}
	return err
}

// isGone reports whether err, of an operation of fsys on the object at path,
// means that the object does not exist. S3 can answer 403 instead of 404 to
// credentials that may not list the whole bucket, as vended ones may not:
// AWS documents it, RustFS does it. A 403 therefore counts only when a listing
// with the same credentials succeeds and does not have the object.
//
// This assumes that a listing that starts after an object was written has it
// (strong read-after-write consistency of LIST), which docs/warehouse-setup.md
// requires of the store. With delayed listings a file that was just uploaded and
// cannot be read for another reason would be taken for a lost one, and the
// verdict is final: the gateway blocks the commit. Asking again at once would not
// help, as it can get the same stale listing.
func isGone(ctx context.Context, fsys iceio.IO, path string, err error) bool {
	if isNotFoundErr(err) {
		return true
	}
	if !isDeniedErr(err) {
		return false
	}
	exists, listErr := isListed(ctx, fsys, path)
	return listErr == nil && !exists
}

// isListed reports whether a listing has the object at path, a full URI. The
// whole key is the prefix, which the policy of vended credentials allows. Without
// an error the listing was read to its end, or to the object.
// Only iceberg-go's blob IO, which S3 uses, can be asked.
func isListed(ctx context.Context, fsys iceio.IO, path string) (bool, error) {
	bucket, ok := fsys.(*blobfs.FileIO)
	_, rest, isURI := strings.Cut(path, "://")
	_, key, hasKey := strings.Cut(rest, "/")
	if !ok || !isURI || !hasKey || key == "" {
		return false, fmt.Errorf("icebergjob: %T cannot list %s", fsys, path)
	}
	objects := bucket.List(&blob.ListOptions{Prefix: key})
	for {
		obj, err := objects.Next(ctx)
		// The iterator ends with io.EOF itself. One that is wrapped is a
		// connection that broke off.
		if err == io.EOF {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if obj.Key == key {
			return true, nil
		}
	}
}

// isDeniedErr reports whether err is a storage's typed answer that access is
// denied. It does not say whether the object exists.
func isDeniedErr(err error) bool {
	return gcerrors.Code(err) == gcerrors.PermissionDenied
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
