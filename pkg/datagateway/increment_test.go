package datagateway

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http/httptest"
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
	if err := f.finish(resp.ReaderId); err != nil {
		f.t.Fatal(err)
	}
}

// finish reads a reader to the end and acknowledges it, as the SDK does.
func (f *incrementFixture) finish(reader string) error {
	f.t.Helper()
	var rows int64
	for _, c := range drainHTTP(f.t, f.s, reader) {
		rows += c.rows
	}
	_, err := f.s.AckReader(context.Background(), &pb.AckReaderRequest{ReaderId: reader, Rows: rows})
	return err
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

// An input opened and left early fails the commit, also if another reader of it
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
	f.refused(`input "orders" (read.mode new) was opened but not read to the end`)
	f.checkpoints(nil)
}

// That every chunk was sent does not make an input read: only the component's
// acknowledgement of all its rows does, over either transport. For an input in
// another mode it does not matter.
func TestIncrementNeedsAcknowledgement(t *testing.T) {
	ctx := context.Background()
	overHTTP := func(s *ServerV2, method, reader, body string) int {
		rec := httptest.NewRecorder()
		s.handleRead(rec, httptest.NewRequest(method, "/data/read/"+reader+"/ack", strings.NewReader(body)))
		return rec.Code
	}
	overGRPC := func(s *ServerV2, reader string, rows int64) codes.Code {
		_, err := s.AckReader(ctx, &pb.AckReaderRequest{ReaderId: reader, Rows: rows})
		return status.Code(err)
	}
	for _, transport := range []string{"http", "grpc"} {
		for _, acked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, acknowledged %v", transport, acked), func(t *testing.T) {
				f := newIncrementFixture(t)
				every := iospec.Input{Table: "raw.orders", Alias: "every", Read: &iospec.Read{Mode: "all"}}
				f.inputs = append(f.inputs, every)
				f.begin()
				for _, name := range []string{"every", "orders"} {
					resp, err := f.open(name)
					if err != nil {
						t.Fatal(err)
					}
					id := resp.ReaderId
					if got := overGRPC(f.s, id, 0); got != codes.FailedPrecondition {
						t.Errorf("acknowledged before the read: %v", got)
					}
					if transport == "http" {
						drainHTTP(t, f.s, id)
					} else if err := f.s.ReadChunk(&pb.ReadChunkRequest{ReaderId: id}, &mockReadChunkStream{ctx: ctx}); err != nil {
						t.Fatal(err)
					}
					if name == "every" || !acked {
						continue
					}
					if transport == "grpc" {
						if got := overGRPC(f.s, id, 1); got != codes.FailedPrecondition {
							t.Errorf("one of two rows: %v", got)
						}
						if got := overGRPC(f.s, "r-404", 2); got != codes.NotFound {
							t.Errorf("unknown reader: %v", got)
						}
						if got := overGRPC(f.s, id, 2); got != codes.OK {
							t.Errorf("ack: %v", got)
						}
						continue
					}
					for _, tc := range []struct {
						method, reader, body string
						want                 int
					}{
						{"GET", id, ``, 405}, {"POST", id, `{}`, 400}, {"POST", id, `{"rows":1}`, 409},
						{"POST", "r-404", `{"rows":2}`, 404}, {"POST", id, `{"rows":2}`, 204},
					} {
						if got := overHTTP(f.s, tc.method, tc.reader, tc.body); got != tc.want {
							t.Errorf("%s %s %s = %d, want %d", tc.method, tc.reader, tc.body, got, tc.want)
						}
					}
				}
				if !acked {
					f.refused(`input "orders"`)
					f.checkpoints(nil)
					return
				}
				f.commit()
				f.checkpoints(map[string]int64{"orders": 10})
			})
		}
	}
}

// stalledWriter is an HTTP response and a gRPC stream whose delivery hangs until
// release, and then returns what release sent. With flush set the write is
// buffered and it is the flush that hangs.
type stalledWriter struct {
	*httptest.ResponseRecorder
	mockReadChunkStream
	flush            bool
	entered, release chan error
}

func (w *stalledWriter) stall() error {
	w.entered <- nil
	return <-w.release
}

func (w *stalledWriter) Write(b []byte) (int, error) {
	if !w.flush {
		if err := w.stall(); err != nil {
			return 0, err
		}
	}
	return w.ResponseRecorder.Write(b)
}

func (w *stalledWriter) FlushError() error {
	if w.flush {
		return w.stall()
	}
	return nil
}

func (w *stalledWriter) Send(*pb.DataChunk) error { return w.stall() }

// An acknowledgement made while the last chunk is still being delivered waits
// for that, and is refused if it fails.
func TestAcknowledgementWaitsForDelivery(t *testing.T) {
	for _, tc := range []struct {
		name             string
		grpc, raw, flush bool
	}{
		{name: "http"}, {name: "http flush", flush: true}, {name: "http raw", raw: true}, {name: "grpc", grpc: true},
	} {
		for _, failure := range []error{errors.New("connection reset"), nil} {
			t.Run(fmt.Sprintf("%s, %v", tc.name, failure), func(t *testing.T) {
				f := newIncrementFixture(t)
				f.begin()
				req := &pb.OpenReaderRequest{Table: "orders", OutputFormat: pb.DataFormat_FORMAT_CSV}
				if tc.raw {
					req.OutputFormat = pb.DataFormat_FORMAT_PARQUET
					f.plane.setTableParts("raw", "orders", f.plane.tables["raw.orders"].schema, rawFakePart([]byte("PAR1"), 2))
				}
				resp, err := f.s.OpenReader(context.Background(), req)
				if err != nil {
					t.Fatal(err)
				}
				w := &stalledWriter{ResponseRecorder: httptest.NewRecorder(), mockReadChunkStream: mockReadChunkStream{ctx: context.Background()},
					flush: tc.flush, entered: make(chan error, 1), release: make(chan error)}
				served := make(chan struct{})
				go func() {
					defer close(served)
					if tc.grpc {
						_ = f.s.ReadChunk(&pb.ReadChunkRequest{ReaderId: resp.ReaderId}, w)
					} else {
						f.s.handleRead(w, httptest.NewRequest("GET", "/data/read/"+resp.ReaderId, nil))
					}
				}()
				<-w.entered
				acked := make(chan error, 1)
				go func() {
					_, err := f.s.AckReader(context.Background(), &pb.AckReaderRequest{ReaderId: resp.ReaderId, Rows: 2})
					acked <- err
				}()
				select {
				case err := <-acked:
					t.Errorf("acknowledged during the delivery: %v", err)
					acked <- err
				case <-time.After(50 * time.Millisecond):
				}
				w.release <- failure
				<-served
				if err := <-acked; (err == nil) != (failure == nil) {
					t.Errorf("ack = %v after the delivery ended with %v", err, failure)
				}
				if failure == nil {
					f.commit()
					return
				}
				f.refused(`input "orders"`)
			})
		}
	}
}

// Reader ids are not guessable: an acknowledgement made for one gateway does not
// count in another, and a refused one does not tell the row count.
func TestReaderIDsAreUnique(t *testing.T) {
	ids := map[string]bool{}
	var earlier string
	for range 2 {
		f := newIncrementFixture(t)
		f.begin()
		resp, err := f.open("orders")
		if err != nil {
			t.Fatal(err)
		}
		if raw, err := hex.DecodeString(resp.ReaderId); err != nil || len(raw) != 16 || ids[resp.ReaderId] {
			t.Errorf("reader id %q, want 128 new bits in hex", resp.ReaderId)
		}
		ids[resp.ReaderId] = true
		drainHTTP(t, f.s, resp.ReaderId)
		if earlier == "" {
			earlier = resp.ReaderId
			continue
		}
		if _, err := f.s.AckReader(context.Background(), &pb.AckReaderRequest{ReaderId: earlier, Rows: 2}); status.Code(err) != codes.NotFound {
			t.Errorf("replayed ack = %v, want NotFound", err)
		}
		if _, err := f.s.AckReader(context.Background(), &pb.AckReaderRequest{ReaderId: resp.ReaderId, Rows: 77}); status.Code(err) != codes.FailedPrecondition || strings.Contains(err.Error(), "2") {
			t.Errorf("ack of a wrong count = %v", err)
		}
		f.refused(`input "orders"`)
	}
}

// A reader of an input in mode new whose open ends after Commit began is
// refused, and closed: Commit did not check it.
func TestCommitFreezesReaders(t *testing.T) {
	f := newIncrementFixture(t)
	f.begin()
	f.read("orders", 0, 10, false)
	writeAndClose(t, f.s, "append")
	committing, finish := make(chan struct{}), make(chan struct{})
	f.s.setCommitPoolForTest(testPool(t, 1, func(context.Context, string) error {
		close(committing)
		<-finish
		return nil
	}))
	opening, resume := make(chan struct{}), make(chan struct{})
	f.plane.beforeOpenReader = func() { close(opening); <-resume }
	opened := make(chan error, 1)
	go func() {
		_, err := f.open("orders")
		opened <- err
	}()
	<-opening
	committed := make(chan error, 1)
	go func() {
		resp, err := commit(f.s)
		if err == nil && !resp.Success {
			err = errors.New(resp.Error)
		}
		committed <- err
	}()
	<-committing
	close(resume)
	if err := <-opened; status.Code(err) != codes.FailedPrecondition {
		t.Errorf("open during Commit = %v, want FailedPrecondition", err)
	}
	close(finish)
	if err := <-committed; err != nil {
		t.Errorf("Commit: %v", err)
	}
	f.plane.beforeOpenReader = nil
	if _, err := f.open("orders"); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("open after Commit = %v, want FailedPrecondition", err)
	}
	if readers, closed, _, _ := f.plane.readerStats(); closed != readers-1 {
		t.Errorf("%d of %d readers closed, want the refused ones", closed, readers)
	}
}

// An acknowledgement that found its reader before Commit, but is recorded after
// it, is refused; not that of an input in another mode, which Commit does not
// look at.
func TestCommitFreezesAcknowledgements(t *testing.T) {
	for want, opened := range map[codes.Code]bool{codes.OK: false, codes.FailedPrecondition: true} { // an input in mode new was left unacknowledged
		f := newIncrementFixture(t)
		f.inputs = append(f.inputs, iospec.Input{Table: "raw.orders", Alias: "every", Read: &iospec.Read{Mode: "all"}})
		f.begin()
		resp, err := f.open(map[bool]string{false: "every", true: "orders"}[opened])
		if err != nil {
			t.Fatal(err)
		}
		drainHTTP(t, f.s, resp.ReaderId)
		rs, _ := f.s.lookupReader(resp.ReaderId)
		waiting := make(chan struct{})
		rs.waiting = func() { close(waiting) }
		rs.serving <- struct{}{} // holds the acknowledgement up
		ack := func() error {
			_, err := f.s.AckReader(context.Background(), &pb.AckReaderRequest{ReaderId: resp.ReaderId, Rows: 2})
			return err
		}
		acked := make(chan error, 1)
		go func() { acked <- ack() }()
		<-waiting // it found the reader
		if opened {
			f.refused(`input "orders"`)
		} else {
			f.commit()
		}
		rs.unlockServe()
		for _, err := range []error{<-acked, ack()} {
			if status.Code(err) != want {
				t.Errorf("ack after Commit = %v, want %s", err, want)
			}
		}
	}
}

// An input that is not in mode new can be opened, read and acknowledged after
// Commit, by gRPC and by HTTP.
func TestReadAfterCommit(t *testing.T) {
	f := newIncrementFixture(t)
	f.inputs = append(f.inputs, iospec.Input{Table: "raw.orders", Alias: "every", Read: &iospec.Read{Mode: "all"}}, iospec.Input{Table: "raw.append"})
	f.set("raw.append", func(*fakePin) {})
	f.begin()
	f.commit()
	for _, table := range []string{"every", "append"} {
		resp, err := f.open(table)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.finish(resp.ReaderId); err != nil {
			t.Errorf("%s: ack after Commit = %v", table, err)
		}
		rec := httptest.NewRecorder()
		f.s.httpHandler().ServeHTTP(rec, httptest.NewRequest("POST", "/data/read/"+resp.ReaderId+"/ack", strings.NewReader(`{"rows": 2}`)))
		if rec.Code != 204 {
			t.Errorf("%s: HTTP ack after Commit = %d %s", table, rec.Code, rec.Body)
		}
	}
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
		f.set("raw.append", func(p *fakePin) { p.other = `component "other"` })
		f.refused(`raw.append, but the table also has rows of component "other"`)
		f.checkpoints(map[string]int64{"orders": 10, "users": 20})
		f.set("raw.append", func(p *fakePin) { p.other = "" })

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

// A table without a snapshot is a position, from which the next run reads
// whatever the table has then. A checkpoint of the table it replaced is gone, so
// that one rebuild is enough.
func TestIncrementNoSnapshot(t *testing.T) {
	f := newIncrementFixture(t)
	f.inputs[0].Read.OnRewrite = "rebuild"
	f.firstRun()
	f.set("raw.orders", func(p *fakePin) { p.snapshot, p.uuid = 0, uuid.New() })
	f.begin()
	f.read("orders", 0, 0, true)
	f.read("users", 0, 20, true)
	f.commit()
	f.checkpoints(map[string]int64{"orders": 0, "users": 20})

	f.set("raw.orders", func(p *fakePin) { p.snapshot = 1 })
	f.begin()
	f.read("orders", 0, 1, false)
	f.read("users", 20, 20, false)
	f.commit()
	f.checkpoints(map[string]int64{"orders": 1, "users": 20})

	// Nothing was read of an empty table that is created again.
	f = newIncrementFixture(t)
	f.set("raw.orders", func(p *fakePin) { p.snapshot = 0 })
	f.begin()
	f.read("orders", 0, 0, false)
	f.commit()
	f.set("raw.orders", func(p *fakePin) { p.snapshot, p.uuid = 3, uuid.New() })
	f.begin()
	f.read("orders", 0, 3, false)
	f.commit()
	f.checkpoints(map[string]int64{"orders": 3})
}

// That the history could not be checked is not a rewrite: it does not rebuild.
func TestIncrementCheckFails(t *testing.T) {
	f := newIncrementFixture(t)
	f.inputs[0].Read.OnRewrite = "rebuild"
	f.firstRun()
	f.set("raw.orders", func(p *fakePin) { p.snapshot, p.failed = 11, errors.New("storage is down") })
	f.begin()
	if _, err := f.open("orders"); err == nil || status.Code(err) == codes.FailedPrecondition || !strings.Contains(err.Error(), "storage is down") {
		t.Errorf("open = %v", err)
	}
	f.set("raw.orders", func(p *fakePin) { p.failed = nil })
	f.read("orders", 10, 11, false)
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
