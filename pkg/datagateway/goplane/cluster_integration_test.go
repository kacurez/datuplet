//go:build integration

package goplane

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// TestIntegrationClusterBy: a new table gets the declared sort order, files
// have ordered row groups per buffer, only files of one buffer carry the order,
// and a replace changes the order while an append cannot.
func TestIntegrationClusterBy(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	ctx := context.Background()
	const ns, tbl, rows = "gw-cluster", "events", 6000

	n := 0
	server := func(mode string, by []iospec.PartitionField, clusterBy ...string) *datagateway.ServerV2 {
		n++
		srv, _ := startReadServer(t, fx, fmt.Sprintf("clust%02d-run", n), iospec.Input{Table: ns + "." + tbl},
			iospec.Output{Table: ns + "." + tbl, Write: &iospec.Write{Mode: mode}, PartitionBy: by, ClusterBy: clusterBy})
		return srv
	}
	// check returns the live files' sort order ids and the ranges of column c.
	check := func(step string, clusterBy []string, c int) (orders []int, ranges [][]keyRange, orderID int) {
		t.Helper()
		tb := loadLK(t, r, ns, tbl)
		columns, orderID := lakekeeper.ClusterColumns(tb)
		if !slices.Equal(columns, clusterBy) {
			t.Fatalf("%s: table clustered by %v, want %v", step, columns, clusterBy)
		}
		tasks, err := tb.Scan().PlanFiles(ctx)
		if err != nil {
			t.Fatal(err)
		}
		fs, err := tb.FS(ctx)
		if err != nil {
			t.Fatal(err)
		}
		total := int64(0)
		for _, task := range tasks {
			total += task.File.Count()
			id := 0
			if p := task.File.SortOrderID(); p != nil {
				id = *p
			}
			orders = append(orders, id)
			f, err := fs.Open(task.File.FilePath())
			if err != nil {
				t.Fatal(err)
			}
			rdr, err := file.NewParquetReader(f.(interface {
				io.ReaderAt
				io.Seeker
			}))
			if err != nil {
				t.Fatal(err)
			}
			ranges = append(ranges, rangesOf(t, rdr, c))
			f.Close()
		}
		if total != rows {
			t.Fatalf("%s: %d rows in %d files, want %d", step, total, len(tasks), rows)
		}
		return orders, ranges, orderID
	}

	// The test server ends a file after 256 KiB: every file is one buffer.
	writeThroughServer(t, server(iospec.WriteModeAppend, nil, "id"), tbl, shuffled(rows))
	orders, ranges, id := check("create", []string{"id"}, 0)
	for i := range orders {
		if orders[i] != id || id == 0 {
			t.Fatalf("file %d has sort order %d, want %d", i, orders[i], id)
		}
		checkFlushes(t, ranges[i], 1)
	}

	_, err := server(iospec.WriteModeAppend, nil, "k").OpenWriter(ctx, &pb.OpenWriterRequest{Table: tbl, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "clusterBy [k] differs from the existing table's sort order [id asc nulls-first]") {
		t.Fatalf("append with another clusterBy: %v", err)
	}

	byK := []iospec.PartitionField{{Column: "k"}}
	writeThroughServer(t, server(iospec.WriteModeReplace, byK, "name", "id"), tbl, shuffled(rows))
	orders, ranges, newID := check("replace", []string{"name", "id"}, 0)
	if len(orders) != 3 || newID == id {
		t.Fatalf("%d files under sort order %d, want one of each of 3 partitions under a new one", len(orders), newID)
	}
	for i := range orders { // name is constant, so id decides
		if orders[i] != newID {
			t.Fatalf("file %d has sort order %d, want %d", i, orders[i], newID)
		}
		checkFlushes(t, ranges[i], 1)
	}

	// Several buffers and row groups per file, straight through the plane.
	target, err := r.LoadOrCreateForWrite(ctx, ns, tbl, nil, lakekeeper.Layout{ClusterBy: []string{"id"}, Replace: true})
	if err != nil {
		t.Fatal(err)
	}
	p := New(Config{Tables: ResolverTables{Resolver: r}})
	defer p.Close()
	w := openWriter(t, p, datagateway.WriterSpec{DataPrefix: target.BasePath, FilePrefix: "part-cluster", Creds: target.VendedCreds, Schema: clusterSchema,
		PartitionSpec: &target.Spec, TableSchema: target.Schema, ClusterBy: target.ClusterBy, SortOrderID: target.SortOrderID,
		BufferBytes: 1, RowGroupRows: 300}) // a buffer per batch
	write(t, w, shuffled(rows/2))
	write(t, w, shuffled(rows/2))
	files, err := w.Close(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	part := &icebergjob.PartitionedFiles{SpecID: target.Spec.ID(), Layout: target.Plan.Layout}
	for _, f := range files {
		paths = append(paths, f.Path)
		part.Tuples = append(part.Tuples, f.Partition)
		part.SortOrderIDs = append(part.SortOrderIDs, f.SortOrderID)
	}
	cat, err := r.Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := icebergjob.CommitTableFiles(ctx, cat, catalog.ToIdentifier(ns, tbl), paths, part, icebergjob.WriteModeFullLoad, nil, "cluster"); err != nil {
		t.Fatal(err)
	}
	orders, ranges, _ = check("several buffers", []string{"id"}, 0)
	for i := range orders {
		if orders[i] != 0 || len(ranges[i]) != 8 { // 1000 rows a buffer
			t.Fatalf("file %d has sort order %d and %d row groups, want none and 8", i, orders[i], len(ranges[i]))
		}
		checkFlushes(t, ranges[i], 2)
	}
}
