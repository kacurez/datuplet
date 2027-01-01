package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"testing"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergtable "github.com/apache/iceberg-go/table"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/google/uuid"
	"gocloud.dev/blob/memblob"

	"github.com/aws/smithy-go"
)

// Only a typed answer of the storage says that a file is gone. The text of an
// error can hold a path, a request id or a proxy's words.
func TestIsNotFoundErr(t *testing.T) {
	bucket := memblob.OpenBucket(nil)
	defer bucket.Close()
	_, gocloud := bucket.NewReader(context.Background(), "gone", nil)
	httpStatus := func(code int) error {
		return &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: code}}, Err: errors.New("x")}
	}
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"nil":             {nil, false},
		"fs":              {&fs.PathError{Op: "open", Path: "p", Err: fs.ErrNotExist}, true},
		"gocloud":         {fmt.Errorf("gcsIO open: %w", gocloud), true},
		"s3 code":         {fmt.Errorf("get: %w", &smithy.GenericAPIError{Code: "NoSuchKey"}), true},
		"s3 status":       {fmt.Errorf("head: %w", httpStatus(404)), true},
		"s3 bucket":       {&smithy.GenericAPIError{Code: "NoSuchBucket"}, false},
		"s3 unavailable":  {httpStatus(503), false},
		"404 in the path": {errors.New("open s3://b/part-404.parquet: connection reset"), false},
		"404 in an id":    {errors.New("SlowDown: request id 7404A"), false},
		"words":           {errors.New("host not found; the server does not exist, no such file, NoSuchKey"), false},
	} {
		if got := isNotFoundErr(tc.err); got != tc.want {
			t.Errorf("%s: isNotFoundErr(%v) = %v", name, tc.err, got)
		}
	}
}

// lostCatalog has no table; the rest is what a test sets.
type lostCatalog struct {
	catalog.Catalog
	loadErr    error
	exists     bool
	existsErr  error
	namespaces []icebergtable.Identifier
	listErr    error
}

func (c lostCatalog) LoadTable(context.Context, icebergtable.Identifier) (*icebergtable.Table, error) {
	return nil, c.loadErr
}
func (c lostCatalog) CheckNamespaceExists(context.Context, icebergtable.Identifier) (bool, error) {
	return c.exists, c.existsErr
}
func (c lostCatalog) ListNamespaces(context.Context, icebergtable.Identifier) ([]icebergtable.Identifier, error) {
	return c.namespaces, c.listErr
}

// A dropped table, also one dropped with its namespace, is told from a catalog
// that does not let the run see it any more.
func TestPinTableTellsDroppedFromLostAccess(t *testing.T) {
	other := []icebergtable.Identifier{{"other"}}
	for name, tc := range map[string]struct {
		cat  lostCatalog
		gone bool
	}{
		"table dropped":              {lostCatalog{loadErr: catalog.ErrNoSuchTable, exists: true}, true},
		"namespace dropped":          {lostCatalog{loadErr: catalog.ErrNoSuchTable, namespaces: other}, true},
		"namespace dropped, by name": {lostCatalog{loadErr: catalog.ErrNoSuchNamespace, namespaces: other}, true},
		"last namespace dropped":     {lostCatalog{loadErr: catalog.ErrNoSuchTable}, true},
		"everything is hidden":       {lostCatalog{loadErr: catalog.ErrNoSuchTable, listErr: rest.ErrForbidden}, false},
		"token expired":              {lostCatalog{loadErr: catalog.ErrNoSuchTable, existsErr: rest.ErrUnauthorized}, false},
		"created again meanwhile":    {lostCatalog{loadErr: catalog.ErrNoSuchTable, namespaces: []icebergtable.Identifier{{"ns"}}}, false},
		"forbidden":                  {lostCatalog{loadErr: rest.ErrForbidden, exists: true}, false},
		"unauthorized":               {lostCatalog{loadErr: rest.ErrUnauthorized, exists: true}, false},
	} {
		_, err := PinTable(tc.cat, uuid.New()).LoadTable(context.Background(), icebergtable.Identifier{"ns", "t"})
		if err == nil || IsNotApplicable(err) != tc.gone || !errors.Is(err, tc.cat.loadErr) {
			t.Errorf("%s: %v, want not applicable = %v", name, err, tc.gone)
		}
	}
}
