//go:build integration

package goplane

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

// incrementHarness runs a component that copies the ids of its inputs in
// read.mode new to the table copy, which it appends to.
type incrementHarness struct {
	*commitHarness
	r    *lakekeeper.Resolver
	p    *Plane
	src  string // bucket of the inputs
	out  iospec.Output
	last []uuid.UUID
}

func newIncrementHarness(t *testing.T, name string, inputs ...iospec.Input) *incrementHarness {
	h := &incrementHarness{commitHarness: newCommitHarness(t), src: name + "-src",
		out: iospec.Output{Table: name + "-out.copy", Write: &iospec.Write{Mode: "append"}}}
	h.inputs = inputs
	h.r = resolver(t, h.fx)
	h.p = New(Config{Tables: ResolverTables{Resolver: h.r}})
	t.Cleanup(func() { h.p.Close() })
	return h
}

func readNew(table, onRewrite string) iospec.Input {
	return iospec.Input{Table: table, Read: &iospec.Read{Mode: "new", OnRewrite: onRewrite}}
}

// write commits rows with ids to an input table.
func (h *incrementHarness) write(mode icebergjob.WriteMode, table string, ids ...int64) {
	h.t.Helper()
	var rows []windowRow
	for _, id := range ids {
		rows = append(rows, windowRow{id, jan(1, 0)})
	}
	lkWrite(h.t, h.r, h.p, h.src, table, mode, nil, rows...)
}

func (h *incrementHarness) add(table string, ids ...int64) {
	h.t.Helper()
	h.write(icebergjob.WriteModeAppend, table, ids...)
}

func (h *incrementHarness) snapshot(table string) int64 {
	h.t.Helper()
	if s := loadLK(h.t, h.r, h.src, table).CurrentSnapshot(); s != nil {
		return s.SnapshotID
	}
	return 0
}

func (h *incrementHarness) compact(table string) {
	h.t.Helper()
	cat, err := h.r.Catalog(context.Background())
	h.must(err)
	res, err := icebergjob.CompactTable(context.Background(), cat, catalog.ToIdentifier(h.src, table),
		icebergjob.CompactOpts{MinInputFiles: 2}, nil, uuid.NewString())
	if err != nil || res.Status != icebergjob.CompactCompacted {
		h.t.Fatalf("compact = %+v, %v", res, err)
	}
}

// start starts a gateway of a new run.
func (h *incrementHarness) start() (*datagateway.ServerV2, uuid.UUID) {
	h.t.Helper()
	run := h.newRun(h.last...)
	h.last = []uuid.UUID{run}
	srv, err := h.gateway(run, stopPoint{}, h.out)
	h.must(err)
	return srv, run
}

// read reads an input to the end and checks its ids and what the component is
// told.
func (h *incrementHarness) read(srv *datagateway.ServerV2, name string, from int64, refresh bool, want ...int64) []int64 {
	h.t.Helper()
	read, open := serverRead(h.t, srv, "", name)
	var ids []int64
	for id, n := range read {
		for range n {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	if !slices.Equal(ids, want) {
		h.t.Errorf("%s: read %v, want %v", name, ids, want)
	}
	if to := h.snapshot(open.Table); open.Range.GetFromSnapshotId() != from || open.Range.GetToSnapshotId() != to || open.FullRefresh != refresh {
		h.t.Errorf("%s: range %v, full refresh %v; want %d to %d, %v", name, open.Range, open.FullRefresh, from, to, refresh)
	}
	if n := len(open.Schema.Columns); n != windowSchema.NumFields() {
		h.t.Errorf("%s: %d columns", name, n)
	}
	return ids
}

func (h *incrementHarness) copy(srv *datagateway.ServerV2, ids []int64) {
	h.t.Helper()
	var rows []partitionEvent
	for _, id := range ids {
		rows = append(rows, partitionEvent{id, "x", 0})
	}
	uploadThroughServer(h.t, srv, "copy", partitionBatch(rows))
}

func (h *incrementHarness) commit(srv *datagateway.ServerV2) {
	h.t.Helper()
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err != nil || !resp.Success {
		h.t.Fatalf("Commit = %+v, %v", resp, err)
	}
}

func (h *incrementHarness) copied(want ...int64) {
	h.t.Helper()
	bucket, table := h.out.BucketAndTable()
	if _, ids := lkScan(h.t, loadLK(h.t, h.r, bucket, table), nil); !slices.Equal(ids, want) {
		h.t.Errorf("copied %v, want %v", ids, want)
	}
}

func (h *incrementHarness) checkpoints(want map[string]int64) {
	h.t.Helper()
	got := map[string]commitproto.Checkpoint{}
	rows, err := h.db.Query(context.Background(), `SELECT checkpoints FROM component_state WHERE pipeline_id = $1`, h.pipeline)
	h.must(err)
	defer rows.Close()
	for rows.Next() {
		h.must(rows.Scan(&got))
	}
	h.must(rows.Err())
	ok := len(got) == len(want)
	for name, snapshot := range want {
		ok = ok && got[name].SnapshotID == snapshot
	}
	if !ok {
		h.t.Errorf("checkpoints = %+v, want %v", got, want)
	}
}

func TestIntegrationReadNew(t *testing.T) {
	ctx := context.Background()
	h := newIncrementHarness(t, "inc", readNew("inc-src.events", ""))
	h.add("events", 1, 2)
	s1 := h.snapshot("events")

	srv, _ := h.start()
	h.copy(srv, h.read(srv, "events", 0, false, 1, 2))
	h.commit(srv)
	h.copied(1, 2)
	h.checkpoints(map[string]int64{"events": s1})

	// A run that fails, and one that does not read everything, advance nothing.
	h.add("events", 3)
	s2 := h.snapshot("events")
	srv, _ = h.start()
	h.copy(srv, h.read(srv, "events", s1, false, 3))
	srv, _ = h.start()
	if _, err := srv.OpenReader(ctx, &pb.OpenReaderRequest{Table: "events", OutputFormat: pb.DataFormat_FORMAT_PARQUET}); err != nil {
		t.Fatal(err)
	}
	h.copy(srv, []int64{3})
	if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "not read to the end") {
		t.Errorf("Commit = %+v, %v", resp, err)
	}
	h.copied(1, 2)
	h.checkpoints(map[string]int64{"events": s1})

	// Nor does a preview, which reads what the next run does.
	id := uuid.New()
	h.must(store.InsertPreview(ctx, h.db, &store.Preview{ID: id, ProjectID: h.project, Workspace: "w", K8sNamespace: "ns",
		Doc: []byte(`{"name":"daily","stages":[{"name":"s","components":[{"name":"` + harnessComponent + `","component":"x:1","outputs":[{"bucket":"raw"}]}]}]}`)}, store.PreviewCaps{}))
	h.preview = &datagateway.PreviewConfig{ID: id.String(), RowLimit: 100}
	scratch := iospec.Output{Table: "pv-" + id.String()[:8] + "-inc-out.copy", Write: h.out.Write}
	srv, err := h.gateway(id, stopPoint{}, scratch)
	h.must(err)
	h.preview = nil
	h.copy(srv, h.read(srv, "events", s1, false, 3))
	h.commit(srv)
	h.checkpoints(map[string]int64{"events": s1})
	h.copied(1, 2)

	srv, run := h.start()
	h.copy(srv, h.read(srv, "events", s1, false, 3))
	h.commit(srv)
	h.copied(1, 2, 3)
	h.checkpoints(map[string]int64{"events": s2})
	if _, err := h.gateway(run, stopPoint{}, h.out); !datagateway.IsAlreadyCommitted(err) {
		t.Errorf("the pod's retry = %v", err)
	}

	srv, _ = h.start()
	h.read(srv, "events", s2, false) // nothing new
	h.commit(srv)
	h.copied(1, 2, 3)

	// Compaction changes no rows: it hides none and repeats none.
	h.add("events", 4)
	h.compact("events")
	h.add("events", 5)
	s3 := h.snapshot("events")
	srv, _ = h.start()
	h.copy(srv, h.read(srv, "events", s2, false, 4, 5))
	h.commit(srv)
	h.copied(1, 2, 3, 4, 5)
	h.compact("events")
	srv, _ = h.start()
	h.read(srv, "events", s3, false)
	h.commit(srv) // without tables
	h.checkpoints(map[string]int64{"events": h.snapshot("events")})
}

// Two inputs advance in one commit, each to its own snapshot.
func TestIntegrationReadNewTwoInputs(t *testing.T) {
	users := readNew("inc2-src.users", "")
	users.Alias = "people"
	h := newIncrementHarness(t, "inc2", readNew("inc2-src.events", ""), users)
	h.add("events", 1)
	h.add("users", 10)
	srv, _ := h.start()
	h.copy(srv, append(h.read(srv, "events", 0, false, 1), h.read(srv, "people", 0, false, 10)...))
	h.commit(srv)
	first := map[string]int64{"events": h.snapshot("events"), "people": h.snapshot("users")}
	h.checkpoints(first)

	h.add("events", 2)
	h.add("users", 11)
	srv, _ = h.start()
	h.copy(srv, append(h.read(srv, "events", first["events"], false, 2), h.read(srv, "people", first["people"], false, 11)...))
	h.commit(srv)
	h.copied(1, 2, 10, 11)
	h.checkpoints(map[string]int64{"events": h.snapshot("events"), "people": h.snapshot("users")})
}

// Whatever changes rows that were read makes the run fail, or with rebuild
// start over.
func TestIntegrationReadNewRewrite(t *testing.T) {
	ctx := context.Background()
	h := newIncrementHarness(t, "inc3")
	for _, tc := range []struct {
		name   string
		change func(table string)
		want   []int64 // the table's ids after change
		reason string
	}{
		{"replace", func(table string) { h.write(icebergjob.WriteModeFullLoad, table, 7, 8) }, []int64{7, 8}, "(operation overwrite)"},
		{"delete", func(table string) {
			lkDelete(t, h.r, h.src, table, iceberg.EqualTo(iceberg.Reference("id"), int64(1)))
		}, []int64{2}, "replaced or deleted rows"},
		{"expired", func(table string) {
			h.add(table, 3)
			txn := loadLK(t, h.r, h.src, table).NewTransaction()
			h.must(txn.ExpireSnapshots(icebergtable.WithOlderThan(0), icebergtable.WithRetainLast(1)))
			_, err := txn.Commit(ctx)
			h.must(err)
		}, []int64{1, 2, 3}, "is expired"},
		{"recreated", func(table string) {
			cat, err := h.r.Catalog(ctx)
			h.must(err)
			h.must(cat.DropTable(ctx, catalog.ToIdentifier(h.src, table)))
			h.add(table, 9)
		}, []int64{9}, "created again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.out.Table = fmt.Sprintf("inc3-out-%s.copy", tc.name)
			h.inputs = []iospec.Input{readNew(h.src+"."+tc.name, "")}
			h.add(tc.name, 1, 2)
			srv, _ := h.start()
			h.copy(srv, h.read(srv, tc.name, 0, false, 1, 2))
			h.commit(srv)

			tc.change(tc.name)
			srv, _ = h.start()
			_, err := srv.OpenReader(ctx, &pb.OpenReaderRequest{Table: tc.name, OutputFormat: pb.DataFormat_FORMAT_PARQUET})
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), tc.reason) || !strings.Contains(err.Error(), "--reset") {
				t.Errorf("open = %v, want %q", err, tc.reason)
			}

			h.inputs[0].Read.OnRewrite = "rebuild"
			srv, _ = h.start()
			h.copy(srv, h.read(srv, tc.name, 0, true, tc.want...))
			h.commit(srv)
			h.copied(tc.want...)

			h.add(tc.name, 20)
			before := h.snapshotBefore(tc.name)
			srv, _ = h.start()
			h.copy(srv, h.read(srv, tc.name, before, false, 20))
			h.commit(srv)
			h.copied(append(tc.want, 20)...)
		})
	}
}

// A table that is created again and still empty is read from its beginning by the
// run after the rebuild, which does not start over once more.
func TestIntegrationReadNewRecreatedEmpty(t *testing.T) {
	ctx := context.Background()
	h := newIncrementHarness(t, "inc4", readNew("inc4-src.events", "rebuild"))
	h.add("events", 1, 2)
	srv, _ := h.start()
	h.copy(srv, h.read(srv, "events", 0, false, 1, 2))
	h.commit(srv)

	cat, err := h.r.Catalog(ctx)
	h.must(err)
	ident := catalog.ToIdentifier(h.src, "events")
	schema := loadLK(t, h.r, h.src, "events").Schema()
	h.must(cat.DropTable(ctx, ident))
	_, err = cat.CreateTable(ctx, ident, schema)
	h.must(err)
	srv, _ = h.start()
	h.copy(srv, h.read(srv, "events", 0, true))
	h.commit(srv)
	h.copied()
	h.checkpoints(map[string]int64{"events": 0})

	h.add("events", 3)
	srv, _ = h.start()
	h.copy(srv, h.read(srv, "events", 0, false, 3))
	h.commit(srv)
	h.copied(3)
	h.checkpoints(map[string]int64{"events": h.snapshot("events")})
}

// A rebuild does not replace rows that another component wrote.
func TestIntegrationRebuildKeepsOtherWriters(t *testing.T) {
	h := newIncrementHarness(t, "inc5", readNew("inc5-src.events", "rebuild"))
	h.add("events", 1)
	srv, _ := h.start()
	h.copy(srv, h.read(srv, "events", 0, false, 1))
	h.commit(srv)
	before := h.snapshot("events")

	bucket, table := h.out.BucketAndTable()
	tbl := loadLK(t, h.r, bucket, table)
	txn := tbl.NewTransaction()
	h.must(txn.AddFiles(context.Background(), []string{h.dataFile(tbl)}, iceberg.Properties{"datuplet.component": "other", "datuplet.pipeline": "daily"}, true))
	_, err := txn.Commit(context.Background())
	h.must(err)

	h.write(icebergjob.WriteModeFullLoad, "events", 7)
	srv, _ = h.start()
	h.copy(srv, h.read(srv, "events", 0, true, 7))
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), `component "other"`) {
		t.Errorf("Commit = %+v, %v", resp, err)
	}
	h.copied(1, 1)
	h.checkpoints(map[string]int64{"events": before})
}

// dataFile is the path of a data file of the table.
func (h *incrementHarness) dataFile(tbl *icebergtable.Table) string {
	h.t.Helper()
	tasks, err := tbl.Scan().PlanFiles(context.Background())
	h.must(err)
	return tasks[0].File.FilePath()
}

// snapshotBefore is the parent of a table's current snapshot.
func (h *incrementHarness) snapshotBefore(table string) int64 {
	h.t.Helper()
	return *loadLK(h.t, h.r, h.src, table).CurrentSnapshot().ParentSnapshotID
}
