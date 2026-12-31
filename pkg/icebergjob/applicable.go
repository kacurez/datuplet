package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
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
// says that something was not found and it is one of paths, else err.
func missingFile(ctx context.Context, tbl *icebergtable.Table, paths []string, err error) error {
	if !isNotFoundErr(err) {
		return err
	}
	fs, fsErr := tbl.FS(ctx)
	if fsErr != nil {
		return err
	}
	for _, path := range paths {
		f, openErr := fs.Open(path)
		if openErr == nil {
			f.Close()
		} else if isNotFoundErr(openErr) {
			return notApplicable("data file %s is gone: %w", path, err)
		}
	}
	return err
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
