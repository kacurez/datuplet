package datagateway

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

var errRewritten = errors.New("snapshot 15 (operation overwrite) replaced or deleted rows")

// incrementFixture runs attempts of one component that reads raw.orders and
// raw.users in mode new, against tables whose snapshots the test sets.
type incrementFixture struct {
	t       *testing.T
	store   *memproto.Store
	tables  *fakeTables
	pins    map[string]fakePin
	inputs  []iospec.Input
	preview *PreviewConfig
	refresh bool // begin answers with full_refresh

	s     *ServerV2
	plane *fakeDataPlane
}

// refreshProtocol asks for a full refresh.
type refreshProtocol struct{ commitProtocol }

func (p refreshProtocol) Begin(ctx context.Context) (*commitproto.BeginResponse, error) {
	resp, err := p.commitProtocol.Begin(ctx)
	if err == nil {
		resp.FullRefresh = true
	}
	return resp, err
}

func newInput(table, onRewrite string) iospec.Input {
	return iospec.Input{Table: table, Read: &iospec.Read{Mode: "new", OnRewrite: onRewrite}}
}

func newIncrementFixture(t *testing.T) *incrementFixture {
	return &incrementFixture{t: t, store: memproto.New(), tables: &fakeTables{},
		pins:   map[string]fakePin{"raw.orders": {uuid: uuid.New(), snapshot: 10}, "raw.users": {uuid: uuid.New(), snapshot: 20}},
		inputs: []iospec.Input{newInput("raw.orders", ""), newInput("raw.users", "")},
	}
}

// set changes the pin that the next attempt gets of a table.
func (f *incrementFixture) set(table string, change func(*fakePin)) {
	pin := f.pins[table]
	change(&pin)
	f.pins[table] = pin
}

// begin starts an attempt of a new run.
func (f *incrementFixture) begin() {
	f.t.Helper()
	run := uuid.NewString()
	f.s, f.plane = newWriteTestServer(f.t, &Config{RunID: run, ComponentName: "loader", PipelineName: "daily", Inputs: f.inputs, Outputs: barrierOutputs()})
	sch, rows := idNameBatch(f.t, f.s.allocator, 1, 2)
	f.t.Cleanup(rows.Release)
	for name := range f.pins {
		bucket, table, _ := strings.Cut(name, ".")
		f.plane.setTable(bucket, table, sch, rows)
	}
	f.plane.pins = f.pins
	f.s.config.Preview = f.preview
	f.s.protocol = f.store.Session(run, "loader", f.preview != nil)
	if f.refresh {
		f.s.protocol = refreshProtocol{f.s.protocol}
	}
	f.s.setCommitPoolForTest(NewCommitPool(CommitPoolConfig{Workers: 1, CatalogFn: okCatalogFn, CommitFn: f.tables.commit}))
	if err := f.s.begin(context.Background()); err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { f.store.FinishRun(run) })
}

func (f *incrementFixture) open(table string) (*pb.OpenReaderResponse, error) {
	return f.s.OpenReader(context.Background(), &pb.OpenReaderRequest{Table: table, OutputFormat: pb.DataFormat_FORMAT_CSV})
}

// read reads a table to the end and checks what the component is told.
func (f *incrementFixture) read(table string, from, to int64, refresh bool) {
	f.t.Helper()
	resp, err := f.open(table)
	if err != nil {
		f.t.Fatalf("open %s: %v", table, err)
	}
	if resp.Range.GetFromSnapshotId() != from || resp.Range.GetToSnapshotId() != to || resp.FullRefresh != refresh {
		f.t.Errorf("%s: range %v, full refresh %v; want %d to %d, %v", table, resp.Range, resp.FullRefresh, from, to, refresh)
	}
	specs := f.plane.readerSpecs
	if got := specs[len(specs)-1].FromSnapshotID; got != from {
		f.t.Errorf("%s: read after snapshot %d, want %d", table, got, from)
	}
	drainHTTP(f.t, f.s, resp.ReaderId)
}

func (f *incrementFixture) commit() {
	f.t.Helper()
	if resp, err := commit(f.s); err != nil || !resp.Success {
		f.t.Fatalf("Commit = %+v, %v", resp, err)
	}
	f.store.FinishRun(f.s.config.RunID)
}

// refused checks that the commit fails for the user, naming what.
func (f *incrementFixture) refused(what string) {
	f.t.Helper()
	before := len(f.tables.commits)
	if resp, err := commit(f.s); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), what) {
		f.t.Errorf("Commit = %+v, %v; want FailedPrecondition with %q", resp, err, what)
	}
	if len(f.tables.commits) != before {
		f.t.Error("a table was committed")
	}
	f.store.FinishRun(f.s.config.RunID)
}

// checkpoints are the snapshots the next run starts after.
func (f *incrementFixture) checkpoints(want map[string]int64) {
	f.t.Helper()
	resp, err := f.store.Session(uuid.NewString(), "loader", true).Begin(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	got := map[string]int64{}
	for name, cp := range resp.Checkpoints {
		got[name] = cp.SnapshotID
		if cp.Table != "raw."+name || cp.TableUUID != f.pins["raw."+name].uuid {
			f.t.Errorf("checkpoint %s = %+v", name, cp)
		}
	}
	if len(got) != len(want) || got["orders"] != want["orders"] || got["users"] != want["users"] {
		f.t.Errorf("checkpoints %v, want %v", got, want)
	}
}

// firstRun reads both inputs in full and commits.
func (f *incrementFixture) firstRun() {
	f.t.Helper()
	f.begin()
	f.read("orders", 0, 10, false)
	f.read("users", 0, 20, false)
	f.commit()
	f.checkpoints(map[string]int64{"orders": 10, "users": 20})
}

// A commit advances exactly the inputs that were read to the end, also one
// without tables.
func TestIncrementAdvances(t *testing.T) {
	f := newIncrementFixture(t)
	f.firstRun()
	if len(f.tables.commits) != 0 {
		t.Errorf("commits = %+v, want none", f.tables.commits)
	}

	f.set("raw.orders", func(p *fakePin) { p.snapshot = 11 })
	f.set("raw.users", func(p *fakePin) { p.snapshot = 21 })
	f.begin()
	f.read("orders", 10, 11, false)
	writeAndClose(t, f.s, "append")
	f.commit()
	f.checkpoints(map[string]int64{"orders": 11, "users": 20}) // users was not opened
	job := f.tables.commits[0]
	if job.Mode != icebergjob.WriteModeAppend || !strings.Contains(job.Props["datuplet.inputs"], `"from_snapshot_id":"10","to_snapshot_id":"11"`) {
		t.Errorf("commit = %+v", job)
	}

	f.begin() // nothing new in orders
	f.read("orders", 11, 11, false)
	f.read("users", 20, 21, false)
	f.commit()
	f.checkpoints(map[string]int64{"orders": 11, "users": 21})

	f.begin()
	f.read("orders", 11, 11, false)
	f.s.Close() // no Commit
	f.checkpoints(map[string]int64{"orders": 11, "users": 21})
}

// An input opened and left early fails the commit, unless another reader of it
// got to the end.
func TestIncrementPartlyRead(t *testing.T) {
	f := newIncrementFixture(t)
	f.begin()
	f.read("users", 0, 20, false)
	resp, err := f.open("orders")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.CloseReader(context.Background(), &pb.CloseReaderRequest{ReaderId: resp.ReaderId}); err != nil {
		t.Fatal(err)
	}
	writeAndClose(t, f.s, "append")
	f.refused(`input "orders" (read.mode new) was opened but not read to the end`)
	f.checkpoints(nil)

	f.begin()
	if _, err := f.open("orders"); err != nil {
		t.Fatal(err)
	}
	f.read("orders", 0, 10, false)
	f.commit()
	f.checkpoints(map[string]int64{"orders": 10})
}

// A Commit that arrives before the gateway noted the delivery of the last chunk
// waits for it.
func TestIncrementCommitAwaitsDelivery(t *testing.T) {
	f := newIncrementFixture(t)
	f.begin()
	resp, err := f.open("orders")
	if err != nil {
		t.Fatal(err)
	}
	rs, _ := f.s.lookupReader(resp.ReaderId)
	rs.serveMu.Lock()
	time.AfterFunc(50*time.Millisecond, func() {
		rs.finishOK()
		rs.serveMu.Unlock()
	})
	f.commit()
	f.checkpoints(map[string]int64{"orders": 10})
}

// All readers of a table that an input in mode new names read one snapshot,
// whichever entry they are opened by.
func TestIncrementPin(t *testing.T) {
	f := newIncrementFixture(t)
	again := newInput("raw.orders", "")
	again.Alias = "again"
	f.inputs = append(f.inputs, again, iospec.Input{Table: "raw.orders", Alias: "every", Read: &iospec.Read{Mode: "all"}})
	f.begin()
	resp, err := f.open("every")
	if err != nil || resp.Range != nil || resp.FullRefresh {
		t.Fatalf("open = %+v, %v", resp, err)
	}
	drainHTTP(t, f.s, resp.ReaderId)
	f.set("raw.orders", func(p *fakePin) { p.snapshot = 11 })
	f.read("orders", 0, 10, false)
	f.read("orders", 0, 10, false)
	f.read("again", 0, 10, false)
	if f.plane.pinned != 2 {
		t.Errorf("%d tables loaded, want 2", f.plane.pinned)
	}
	f.commit()
	resp2, err := f.store.Session(uuid.NewString(), "loader", true).Begin(context.Background())
	if err != nil || len(resp2.Checkpoints) != 2 || resp2.Checkpoints["again"].SnapshotID != 10 {
		t.Errorf("checkpoints = %+v, %v", resp2, err)
	}
}

func TestIncrementRewriteFails(t *testing.T) {
	for name, change := range map[string]func(*fakePin){
		"rewritten":     func(p *fakePin) { p.snapshot, p.rewrite = 16, errRewritten },
		"created again": func(p *fakePin) { p.snapshot, p.uuid = 1, uuid.New() },
	} {
		t.Run(name, func(t *testing.T) {
			f := newIncrementFixture(t)
			f.firstRun()
			before := f.pins["raw.orders"]
			f.set("raw.orders", change)
			f.begin()
			_, err := f.open("orders")
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("open = %v", err)
			}
			wants := []string{"orders", "raw.orders", "onRewrite: rebuild", "datuplet pipeline state daily --component loader --reset"}
			if name == "rewritten" {
				wants = append(wants, errRewritten.Error())
			}
			for _, want := range wants {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not say %q", err, want)
				}
			}
			// The other input is not concerned.
			f.read("users", 20, 20, false)
			f.pins["raw.orders"] = before
			f.checkpoints(map[string]int64{"orders": 10, "users": 20})
		})
	}
}

// A rebuild reads every input in mode new in full and replaces the append
// outputs.
func TestIncrementRebuild(t *testing.T) {
	for _, asked := range []bool{false, true} {
		f := newIncrementFixture(t)
		f.inputs[0].Read.OnRewrite = "rebuild"
		f.firstRun()
		f.set("raw.users", func(p *fakePin) { p.snapshot = 21 })
		if f.refresh = asked; !asked {
			f.set("raw.orders", func(p *fakePin) { p.snapshot, p.rewrite = 16, errRewritten })
		}
		to := f.pins["raw.orders"].snapshot

		f.begin()
		f.read("orders", 0, to, true)
		writeAndClose(t, f.s, "append")
		f.refused(`did not read input "users"`)
		f.checkpoints(map[string]int64{"orders": 10, "users": 20})

		f.begin()
		f.read("users", 0, 21, true)
		f.read("orders", 0, to, true)
		writeAndClose(t, f.s, "append")
		writeAndClose(t, f.s, "replace_partitions")
		f.commit()
		f.checkpoints(map[string]int64{"orders": to, "users": 21})
		var modes []icebergjob.WriteMode
		for _, job := range f.tables.commits {
			modes = append(modes, job.Mode)
		}
		if !slices.Equal(modes, []icebergjob.WriteMode{icebergjob.WriteModeFullLoad, icebergjob.WriteModeReplacePartitions}) {
			t.Errorf("asked %v: committed with %v", asked, modes)
		}
	}
}

// A full refresh whose component opens no input does not empty what it appends
// to.
func TestIncrementRefreshUnread(t *testing.T) {
	f := newIncrementFixture(t)
	f.refresh = true
	f.begin()
	writeAndClose(t, f.s, "append")
	f.refused("did not read input")
}

// A table without a snapshot has no rows and no position to remember.
func TestIncrementNoSnapshot(t *testing.T) {
	f := newIncrementFixture(t)
	f.set("raw.orders", func(p *fakePin) { p.snapshot = 0 })
	f.begin()
	f.read("orders", 0, 0, false)
	f.commit()
	f.checkpoints(nil)
}

// A preview reads what the next run would, except of the preview's own tables,
// and advances nothing.
func TestIncrementPreview(t *testing.T) {
	f := newIncrementFixture(t)
	f.firstRun()
	f.set("raw.orders", func(p *fakePin) { p.snapshot = 11 })
	f.preview = &PreviewConfig{ID: "0a1b2c3d-1111-4111-8111-111111111111", RowLimit: 10}
	f.pins["pv-0a1b2c3d-raw.users"] = fakePin{uuid: uuid.New(), snapshot: 5}
	f.inputs = []iospec.Input{newInput("raw.orders", ""), newInput("pv-0a1b2c3d-raw.users", "")}
	f.begin()
	f.read("orders", 10, 11, false)
	f.read("users", 0, 5, false)
	writeAndClose(t, f.s, "append")
	f.commit()
	f.checkpoints(map[string]int64{"orders": 10, "users": 20})
}

// A table that cannot be loaded fails its own reads only.
func TestIncrementLoadError(t *testing.T) {
	f := newIncrementFixture(t)
	users := f.pins["raw.users"]
	delete(f.pins, "raw.users")
	f.begin()
	if _, err := f.open("users"); err == nil || status.Code(err) == codes.FailedPrecondition {
		t.Errorf("open users = %v", err)
	}
	f.read("orders", 0, 10, false)
	f.plane.pins["raw.users"] = users // the plan stands
	if _, err := f.open("users"); err == nil {
		t.Error("users opened after the plan was made without it")
	}
	f.commit()
	f.checkpoints(map[string]int64{"orders": 10})
}
