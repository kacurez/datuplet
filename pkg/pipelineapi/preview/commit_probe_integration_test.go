//go:build integration

package preview_test

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	iceberg "github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/commitproto"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
	"github.com/datuplet/datuplet/pkg/pipelineapi/preview"
)

// What abandoning a commit reports, read from a real Lakekeeper. The test is in
// this package for its harness.
func TestCommitProbe_RealLakekeeper(t *testing.T) {
	url, project, token := preview.StartLakekeeperWarehouse(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cli, err := catalogwriter.NewClient(ctx, catalogwriter.ClientConfig{URI: url, Warehouse: "wh", ProjectID: project, TokenProvider: token})
	if err != nil {
		t.Fatal(err)
	}
	const ns = "mart"
	if err := cli.Catalog.CreateNamespace(ctx, icebergtable.Identifier{ns}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	tables := map[string]*icebergtable.Table{}
	in := commitproto.Intent{}
	for _, name := range []string{"done", "other", "empty"} {
		tbl, err := cli.Catalog.CreateTable(ctx, icebergtable.Identifier{ns, name}, schema)
		if err != nil {
			t.Fatal(err)
		}
		tables[name] = tbl
		in.Tables = append(in.Tables, commitproto.TableIntent{Namespace: ns, Table: name, TableUUID: tbl.Metadata().TableUUID()})
	}
	in.Tables = append(in.Tables, commitproto.TableIntent{Namespace: ns, Table: "dropped", TableUUID: uuid.New()})
	intent := commitproto.NewPreparedIntent(uuid.New(), uuid.New(), 1, in)

	// done has the commit and a later one; other has only a commit of another key.
	appendKeyed(ctx, t, tables["done"], intent.CommitKeys["mart.done"])
	tbl, err := cli.Catalog.LoadTable(ctx, icebergtable.Identifier{ns, "done"})
	if err != nil {
		t.Fatal(err)
	}
	keyed := tbl.CurrentSnapshot().SnapshotID
	appendKeyed(ctx, t, tbl, "a later key")
	appendKeyed(ctx, t, tables["other"], "another key")

	got := make([]apihttp.TableOutcome, len(in.Tables))
	for i := range got {
		got[i].Status = apihttp.TableUnknown
	}
	apihttp.NewCatalogCommitProbe(url, token, func(context.Context, string) (lakekeeper.Warehouse, error) {
		return lakekeeper.Warehouse{Name: "wh"}, nil
	})(ctx, project, intent, got)

	want := []apihttp.TableOutcome{
		{Status: apihttp.TableCommitted, SnapshotID: keyed},
		{Status: apihttp.TableNotCommitted},
		{Status: apihttp.TableNotCommitted},
		{Status: apihttp.TableUnknown},
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s = %+v, want %+v", in.Tables[i].Name(), got[i], want[i])
		}
	}
}

// appendKeyed commits one row in a snapshot that carries key.
func appendKeyed(ctx context.Context, t *testing.T, tbl *icebergtable.Table, key string) {
	t.Helper()
	sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	b := array.NewInt64Builder(memory.DefaultAllocator)
	defer b.Release()
	b.Append(1)
	col := b.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(sc, []arrow.Array{col}, 1)
	defer rec.Release()
	rows := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer rows.Release()
	txn := tbl.NewTransaction()
	if err := txn.AppendTable(ctx, rows, 1, iceberg.Properties{"datuplet.commit-key": key}); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}
