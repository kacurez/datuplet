package datagateway

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dglakekeeper "github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// recordCommits makes s's pool record "<table> <mode> <paths>" per commit
// instead of committing.
func recordCommits(s *ServerV2) func() []string {
	var mu sync.Mutex
	var got []string
	s.setCommitPoolForTest(NewCommitPool(CommitPoolConfig{
		Workers: 1, MaxQueueSize: 8, CatalogFn: okCatalogFn,
		CommitFn: func(_ context.Context, _ catalog.Catalog, ident icebergtable.Identifier,
			paths []string, _ *icebergjob.PartitionedFiles, mode icebergjob.WriteMode, _ string) (*icebergjob.CommitResult, error) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, strings.Join(ident, ".")+" "+string(mode)+" "+strings.Join(paths, ","))
			return &icebergjob.CommitResult{DataFilesAdded: len(paths), SnapshotIDAfter: "1"}, nil
		},
	}))
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(got)
	}
}

func openClose(t *testing.T, s *ServerV2, table string) {
	t.Helper()
	open, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: table, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
	if err != nil {
		t.Fatalf("OpenWriter %s: %v", table, err)
	}
	if _, err := s.CloseWriter(context.Background(), &pb.CloseWriterRequest{WriterId: open.WriterId}); err != nil {
		t.Fatalf("CloseWriter %s: %v", table, err)
	}
}

// Only a replace table with an opened writer is emptied: not one that is
// declared and never opened, not an append one.
func TestZeroRowsCommitOnlyOpenedReplaceTables(t *testing.T) {
	s, _ := newWriteTestServer(t, &Config{Outputs: []iospec.Output{
		{Table: "raw.opened"}, {Table: "raw.unopened"}, {Table: "raw.log", Write: &iospec.Write{Mode: "append"}},
	}})
	commits := recordCommits(s)
	openClose(t, s, "opened")
	openClose(t, s, "log")
	if got := commits(); len(got) != 0 {
		t.Fatalf("commits before Commit: %q", got)
	}
	resp, err := s.Commit(context.Background(), &pb.CommitRequest{})
	if err != nil || !resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	if got, want := commits(), []string{"raw.opened FULL_LOAD "}; !slices.Equal(got, want) {
		t.Fatalf("commits = %q, want %q", got, want)
	}
}

// Zero rows and no schema: a missing table stays missing, an existing one is
// emptied.
func TestZeroRowsReplaceWithoutSchema(t *testing.T) {
	s, _, cat := partitionedServer(t)
	commits := recordCommits(s)
	openClose(t, s, "orders")
	resp, err := s.Commit(context.Background(), &pb.CommitRequest{})
	if err != nil || !resp.Success || resp.Buckets[0].Tables[0].Status != pb.TableCommitResult_STATUS_SKIPPED {
		t.Fatalf("Commit = %+v, %v; want success, SKIPPED", resp, err)
	}
	if got := commits(); len(got) != 0 {
		t.Fatalf("commits for a missing table: %q", got)
	}

	s, _, cat = partitionedServer(t)
	ctx := context.Background()
	if err := cat.CreateNamespace(ctx, icebergtable.Identifier{"raw"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := cat.CreateTable(ctx, icebergtable.Identifier{"raw", "orders"},
		iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})); err != nil {
		t.Fatal(err)
	}
	commits = recordCommits(s)
	openClose(t, s, "orders")
	if resp, err := s.Commit(ctx, &pb.CommitRequest{}); err != nil || !resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	if got, want := commits(), []string{"raw.orders FULL_LOAD "}; !slices.Equal(got, want) {
		t.Fatalf("commits = %q, want %q", got, want)
	}
}

func TestSecondWriterOfReplaceTableRejected(t *testing.T) {
	s, _ := newWriteTestServer(t, &Config{Outputs: []iospec.Output{
		{Table: "raw.orders", Alias: "o"}, {Bucket: "raw", Write: &iospec.Write{Mode: "append"}},
	}})
	openClose(t, s, "o")
	_, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: "o", InputFormat: pb.DataFormat_FORMAT_CSV})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "raw.orders already has a writer") {
		t.Fatalf("second replace writer: %v, want FailedPrecondition", err)
	}
	openClose(t, s, "log")
	openClose(t, s, "log")
}

func replacePartitionsOutput(fields ...iospec.PartitionField) []iospec.Output {
	return []iospec.Output{{Table: "raw.orders", Write: &iospec.Write{Mode: "replace_partitions"}, PartitionBy: fields}}
}

// A replace_partitions writer needs a partitioned table: at OpenWriter when
// the table exists or the entry declares no partitions, on the first chunk
// when the table appeared in between.
func TestReplacePartitionsNeedsPartitionedTable(t *testing.T) {
	ctx := context.Background()
	byName := iospec.PartitionField{Column: "name"}
	create := func(t *testing.T, cat catalog.Catalog) {
		t.Helper()
		if err := cat.CreateNamespace(ctx, icebergtable.Identifier{"raw"}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.CreateTable(ctx, icebergtable.Identifier{"raw", "orders"}, iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
			iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String})); err != nil {
			t.Fatal(err)
		}
	}
	open := func(s *ServerV2) (*pb.OpenWriterResponse, error) {
		return s.OpenWriter(ctx, &pb.OpenWriterRequest{Table: "orders", InputFormat: pb.DataFormat_FORMAT_CSV})
	}
	rejected := func(t *testing.T, err error) {
		t.Helper()
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "raw.orders is not partitioned") {
			t.Fatalf("err = %v, want InvalidArgument naming the unpartitioned table", err)
		}
	}

	t.Run("existing table", func(t *testing.T) {
		s, _, cat := partitionedServer(t)
		s.config.Outputs = replacePartitionsOutput(byName)
		create(t, cat)
		_, err := open(s)
		rejected(t, err)
	})
	t.Run("missing table, only void fields", func(t *testing.T) {
		s, _, _ := partitionedServer(t)
		s.config.Outputs = replacePartitionsOutput(iospec.PartitionField{Column: "name", Transform: "void"})
		_, err := open(s)
		rejected(t, err)
	})
	t.Run("table created after OpenWriter", func(t *testing.T) {
		s, p, cat := partitionedServer(t)
		s.config.Outputs = replacePartitionsOutput(byName)
		w, err := open(s)
		if err != nil {
			t.Fatal(err)
		}
		create(t, cat)
		for range 2 {
			_, err = s.WriteChunk(ctx, &pb.WriteChunkRequest{WriterId: w.WriterId, Data: []byte("id,name\n1,a\n")})
			rejected(t, err)
		}
		if len(p.writers) != 0 {
			t.Fatalf("%d plane writers opened", len(p.writers))
		}
	})
}

// replace_partitions replaces the partitions the table has, so a declared
// partitionBy that is not the table's is rejected. Other modes write with the
// table's spec.
func TestReplacePartitionsNeedsDeclaredSpec(t *testing.T) {
	ctx := context.Background()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.Timestamp})
	month, day := iospec.PartitionField{Column: "ts", Transform: "month"}, iospec.PartitionField{Column: "ts", Transform: "day"}
	id, bucket := iospec.PartitionField{Column: "id"}, iospec.PartitionField{Column: "id", Transform: "bucket[4]"}
	create := func(t *testing.T, cat catalog.Catalog, fields ...iospec.PartitionField) {
		t.Helper()
		spec, err := dglakekeeper.BuildPartitionSpec(partitionFields(&iospec.Output{PartitionBy: fields}), schema)
		if err != nil {
			t.Fatal(err)
		}
		if err := cat.CreateNamespace(ctx, icebergtable.Identifier{"raw"}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.CreateTable(ctx, icebergtable.Identifier{"raw", "orders"}, schema, catalog.WithPartitionSpec(&spec)); err != nil {
			t.Fatal(err)
		}
	}
	open := func(s *ServerV2) (*pb.OpenWriterResponse, error) {
		return s.OpenWriter(ctx, &pb.OpenWriterRequest{Table: "orders", InputFormat: pb.DataFormat_FORMAT_CSV})
	}
	type fields = []iospec.PartitionField
	for _, tc := range []struct {
		name            string
		table, declared fields
		want            string // "" when accepted
	}{
		{"same", fields{month, bucket}, fields{month, bucket}, ""},
		{"transform", fields{month}, fields{day}, "partitionBy [day(ts)] differs from the existing table's partition spec [month(ts)]"},
		{"column", fields{id}, fields{{Column: "ts"}}, "partitionBy [identity(ts)] differs from the existing table's partition spec [identity(id)]"},
		{"order", fields{month, bucket}, fields{bucket, month}, "partitionBy [bucket[4](id), month(ts)] differs"},
		{"fewer fields", fields{day, bucket}, fields{day}, "partition spec [day(ts), bucket[4](id)]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, cat := partitionedServer(t)
			s.config.Outputs = replacePartitionsOutput(tc.declared...)
			create(t, cat, tc.table...)
			_, err := open(s)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "raw.orders") {
				t.Fatalf("err = %v, want FailedPrecondition with %q", err, tc.want)
			}
		})
	}

	t.Run("append keeps the table's spec", func(t *testing.T) {
		s, _, cat := partitionedServer(t)
		s.config.Outputs = []iospec.Output{{Table: "raw.orders", Write: &iospec.Write{Mode: "append"}, PartitionBy: fields{day}}}
		create(t, cat, month)
		if _, err := open(s); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("table created after OpenWriter", func(t *testing.T) {
		s, p, cat := partitionedServer(t)
		s.config.Outputs = replacePartitionsOutput(day)
		w, err := open(s)
		if err != nil {
			t.Fatal(err)
		}
		create(t, cat, month)
		row := []byte("id,ts\n1,2026-01-02T03:04:05\n")
		if _, err = s.WriteChunk(ctx, &pb.WriteChunkRequest{WriterId: w.WriterId, Data: row}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("WriteChunk: %v, want FailedPrecondition", err)
		}
		resp := httpWrite(s, w.WriterId, row)
		if e := decodeHTTPError(t, resp); resp.Code != http.StatusBadRequest || e.Code != "FAILED_PRECONDITION" {
			t.Fatalf("HTTP = %d %+v, want 400 FAILED_PRECONDITION", resp.Code, e)
		}
		if len(p.writers) != 0 {
			t.Fatalf("%d plane writers opened", len(p.writers))
		}
	})
}

// One writer per table, as for replace; without rows nothing is committed.
func TestReplacePartitionsWriters(t *testing.T) {
	s, _ := newWriteTestServer(t, &Config{Outputs: replacePartitionsOutput(iospec.PartitionField{Column: "name"})})
	commits := recordCommits(s)
	openClose(t, s, "orders")
	_, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: "orders", InputFormat: pb.DataFormat_FORMAT_CSV})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "write.mode replace_partitions takes one writer") {
		t.Fatalf("second writer: %v, want FailedPrecondition", err)
	}
	resp, err := s.Commit(context.Background(), &pb.CommitRequest{})
	if err != nil || !resp.Success || resp.Buckets[0].Tables[0].Status != pb.TableCommitResult_STATUS_SKIPPED {
		t.Fatalf("Commit = %+v, %v; want success, SKIPPED", resp, err)
	}
	if got := commits(); len(got) != 0 {
		t.Fatalf("commits without rows: %q", got)
	}
}

// Empty commits have no paths to tell two components of a run apart.
func TestEmptyCommitKeyPerComponent(t *testing.T) {
	keys := map[string]bool{}
	for _, component := range []string{"a", "b", "a"} {
		pool := NewCommitPool(CommitPoolConfig{
			Workers: 1, MaxQueueSize: 1, CatalogFn: okCatalogFn,
			CommitFn: func(_ context.Context, _ catalog.Catalog, _ icebergtable.Identifier,
				_ []string, _ *icebergjob.PartitionedFiles, _ icebergjob.WriteMode, key string) (*icebergjob.CommitResult, error) {
				keys[key] = true
				return &icebergjob.CommitResult{}, nil
			},
		})
		if err := pool.Dispatch(context.Background(), CommitJob{WriterID: "w1", Namespace: "raw", Table: "t", RunID: "r",
			Mode: icebergjob.WriteModeFullLoad, Component: component}); err != nil {
			t.Fatal(err)
		}
		pool.Wait(context.Background())
		pool.Cancel()
	}
	if len(keys) != 2 {
		t.Fatalf("%d keys for components a, b, a; want 2", len(keys))
	}
}
