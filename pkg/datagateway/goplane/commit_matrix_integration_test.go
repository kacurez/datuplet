//go:build integration

package goplane

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	dgschema "github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// The failure-injection matrix of the commit protocol. A component reads the
// new rows of a table and writes them to two tables, a and b, in each write
// mode. Whatever stops, stalls or repeats its commit, check finds every row
// there exactly once, and the checkpoint at the end of what was read.

var matrixModes = []string{iospec.WriteModeAppend, iospec.WriteModeReplace, iospec.WriteModeReplacePartitions}

// commitMatrix is one case: a pipeline, its tables and what they must hold.
type commitMatrix struct {
	*incrementHarness
	mode    string
	ns      string // bucket of the output tables
	outputs []iospec.Output
	gate    *commitGate

	want    map[string][]partitionEvent
	from    int64       // the checkpoint of the input, 0 without one
	runs    []uuid.UUID // that committed, in order
	foreign int         // commits another writer made to each output table
}

func newCommitMatrix(t *testing.T, mode string) *commitMatrix {
	name := "mx-" + uuid.NewString()[:8]
	m := &commitMatrix{mode: mode, ns: name + "-out", want: map[string][]partitionEvent{},
		incrementHarness: newIncrementHarness(t, name, readNew(name+"-src.events", ""))}
	write := &iospec.Write{Mode: mode}
	m.outputs = []iospec.Output{{Table: m.ns + ".a", Write: write}, {Table: m.ns + ".b", Write: write}}
	if mode == iospec.WriteModeReplacePartitions {
		m.outputs[0].PartitionBy = []iospec.PartitionField{{Column: "ts", Transform: "day"}}
		m.outputs[1].PartitionBy = []iospec.PartitionField{{Column: "name", Transform: "identity"}}
		// The mode is refused with nothing but new inputs. This one is not read.
		m.inputs = append(m.inputs, iospec.Input{Table: name + "-src.lookup", Read: &iospec.Read{Mode: iospec.ReadModeAll}})
	}
	for _, f := range iospec.ValidateComponent("matrix", m.inputs, m.outputs) {
		t.Fatalf("the component is not valid: %+v", f)
	}
	m.gate = newCommitGate(t, m.fx)
	through := *m.fx // of the gateways; m.r is not through the gate
	through.lkPort = m.gate.port
	m.fx = &through
	return m
}

func (m *commitMatrix) names() []string { return []string{m.ns + ".a", m.ns + ".b"} }

// events are the rows that the component writes to a table for the input rows
// ids. Two consecutive ids from an even one on share a partition of either table.
func (m *commitMatrix) events(table string, ids ...int64) (rows []partitionEvent) {
	for _, id := range ids {
		row := partitionEvent{id: id, name: fmt.Sprintf("n%d", id%100/2), day: int(id % 100 / 2)}
		if table == "b" {
			row.id += 1000
		}
		rows = append(rows, row)
	}
	return rows
}

// load has the component read the input, which must have the new rows ids, and
// write them. Without write it writes no rows, but opens its writers.
func (m *commitMatrix) load(srv *datagateway.ServerV2, write bool, ids ...int64) {
	m.t.Helper()
	m.read(srv, "events", m.from, false, ids...)
	for _, table := range []string{"a", "b"} {
		if write && len(ids) > 0 {
			uploadThroughServer(m.t, srv, table, partitionBatch(m.events(table, ids...)))
		} else {
			openCloseEmpty(m.t, srv, table)
		}
	}
}

// loaded notes that the commit of run is made: it wrote ids and read the input
// up to the snapshot to.
func (m *commitMatrix) loaded(run uuid.UUID, to int64, ids ...int64) {
	m.runs, m.from = append(m.runs, run), to
	for _, table := range []string{"a", "b"} {
		rows := m.events(table, ids...)
		kept := m.want[table]
		switch m.mode {
		case iospec.WriteModeReplace:
			kept = nil
		case iospec.WriteModeReplacePartitions:
			kept = slices.DeleteFunc(slices.Clone(kept), func(old partitionEvent) bool {
				return slices.ContainsFunc(rows, func(r partitionEvent) bool { return r.day == old.day })
			})
		}
		m.want[table] = append(slices.Clone(kept), rows...)
	}
}

func (m *commitMatrix) boot(run uuid.UUID, stop stopPoint) *datagateway.ServerV2 {
	m.t.Helper()
	srv, err := m.gateway(run, stop, m.outputs...)
	m.must(err)
	return srv
}

// loadAll makes the whole load of run, whose input has the new rows ids.
func (m *commitMatrix) loadAll(run uuid.UUID, ids ...int64) {
	m.t.Helper()
	srv := m.boot(run, stopPoint{})
	m.load(srv, true, ids...)
	m.commit(srv)
	m.loaded(run, m.snapshot("events"), ids...)
	m.check()
}

// stop makes a load that dies at the stop point.
func (m *commitMatrix) stop(run uuid.UUID, stop stopPoint, write bool, ids ...int64) {
	m.t.Helper()
	srv := m.boot(run, stop)
	m.load(srv, write, ids...)
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err == nil && resp.Success {
		m.t.Fatalf("%s: Commit = %+v, want a failure", stop, resp)
	}
	names := m.names()
	if !(write && len(ids) > 0) && m.mode != iospec.WriteModeReplace {
		names = nil // no rows, no commit
	}
	m.stopped(run, names...)
}

// recover starts the gateway that carries out the commit of run, and returns the
// run that is to go on: run itself in a retry of the pod, where there is nothing
// left to do, else the next one.
func (m *commitMatrix) recover(run uuid.UUID, retry bool) (uuid.UUID, *datagateway.ServerV2) {
	m.t.Helper()
	if retry {
		m.alreadyCommitted(run)
		return run, nil
	}
	next := m.newRun(run)
	return next, m.boot(next, stopPoint{})
}

func (m *commitMatrix) alreadyCommitted(run uuid.UUID) {
	m.t.Helper()
	if _, err := m.gateway(run, stopPoint{}, m.outputs...); !datagateway.IsAlreadyCommitted(err) {
		m.t.Fatalf("the retry of the pod got %v", err)
	}
}

// foreignAppend has a writer that is not part of the protocol append the rows
// ids to both output tables.
func (m *commitMatrix) foreignAppend(ids ...int64) {
	m.t.Helper()
	ctx := context.Background()
	cat, err := m.r.Catalog(ctx)
	m.must(err)
	for _, table := range []string{"a", "b"} {
		target := m.create(table)
		rec := partitionBatch(m.events(table, ids...))
		key := "foreign-" + uuid.NewString()
		w, err := m.p.OpenTableWriter(ctx, datagateway.WriterSpec{DataPrefix: target.BasePath, FilePrefix: key, Schema: eventSchema,
			Creds: target.VendedCreds, Table: m.ns + "." + table, PartitionSpec: &target.Spec, TableSchema: target.Schema})
		m.must(err)
		m.must(w.Write(ctx, rec))
		rec.Release()
		files, err := w.Close(ctx)
		m.must(err)
		var part *icebergjob.PartitionedFiles
		if !target.Spec.IsUnpartitioned() {
			part = &icebergjob.PartitionedFiles{SpecID: files[0].SpecID}
			for _, f := range files {
				part.Tuples = append(part.Tuples, f.Partition)
			}
		}
		_, err = icebergjob.CommitTableFiles(ctx, cat, catalog.ToIdentifier(m.ns, table), paths(files), part, icebergjob.WriteModeAppend, nil, key)
		m.must(err)
		m.want[table] = append(m.want[table], m.events(table, ids...)...)
	}
	m.foreign++
}

// create returns an output table, which it creates if it does not exist.
func (m *commitMatrix) create(table string) *lakekeeper.WriterTarget {
	m.t.Helper()
	target, err := m.r.LoadOrCreateForWrite(context.Background(), m.ns, table, func(context.Context) (*dgschema.Schema, error) {
		return dgschema.NewSchemaFromArrow(eventSchema)
	}, lakekeeper.Layout{})
	m.must(err)
	return target
}

// check compares everything that is stored with the commits made so far.
func (m *commitMatrix) check() {
	m.t.Helper()
	ctx := context.Background()

	var intents int
	m.must(m.db.QueryRow(ctx, "SELECT count(*) FROM commit_intents").Scan(&intents))
	if intents != 0 {
		m.t.Errorf("%d unresolved intents: %+v", intents, m.unresolved())
	}
	m.checkpoints(map[string]int64{"events": m.from})

	records := map[uuid.UUID]commitproto.CommitRecord{}
	rows, err := m.db.Query(ctx, "SELECT run_id, result FROM component_commits")
	m.must(err)
	defer rows.Close()
	n := 0
	for ; rows.Next(); n++ {
		var run uuid.UUID
		var rec commitproto.CommitRecord
		m.must(rows.Scan(&run, &rec))
		records[run] = rec
	}
	m.must(rows.Err())
	if n != len(m.runs) {
		m.t.Errorf("%d commits are recorded, want %d", n, len(m.runs))
	}
	made := map[string]int{} // snapshots per table
	from := int64(0)
	for _, run := range m.runs {
		rec, ok := records[run]
		if !ok || len(rec.Inputs) != 1 || rec.Inputs[0].FromSnapshotID != from {
			m.t.Fatalf("run %s: record %+v (found: %v), want one of the input from snapshot %d on", run, rec, ok, from)
		}
		from = rec.Inputs[0].ToSnapshotID
		for _, r := range rec.Tables {
			ns, table, _ := strings.Cut(r.Table, ".")
			tbl := loadLK(m.t, m.r, ns, table)
			key := commitproto.CommitKey(rec.IntentID, r.Table)
			snap := tbl.SnapshotByID(r.SnapshotID)
			if snap == nil || snap.Summary.Properties["datuplet.commit-key"] != key {
				m.t.Errorf("run %s: the recorded snapshot of %+v is %+v", run, r, snap)
			}
			if n := snapshotsWith(tbl, "datuplet.run-id", run.String()); n != 1 {
				m.t.Errorf("run %s: %d snapshots of %s", run, n, r.Table)
			}
			made[r.Table]++
		}
	}
	if from != m.from {
		m.t.Errorf("the last commit read up to snapshot %d, want %d", from, m.from)
	}

	for i, table := range []string{"a", "b"} {
		tbl := loadLK(m.t, m.r, m.ns, table)
		keys := map[string]int{}
		for _, s := range tbl.Metadata().Snapshots() {
			keys[s.Summary.Properties["datuplet.commit-key"]]++
		}
		for key, n := range keys {
			if key == "" || n != 1 {
				m.t.Errorf("%s: %d snapshots with the commit key %q", table, n, key)
			}
		}
		if got, want := len(tbl.Metadata().Snapshots()), made[m.names()[i]]+m.foreign; got != want {
			m.t.Errorf("%s: %d snapshots, want %d", table, got, want)
		}
		if got, want := m.rows(table), eventRows(m.t, m.want[table]); !slices.Equal(got, want) {
			m.t.Errorf("%s holds\n%s\nwant\n%s", table, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
}

// rows reads the whole rows of an output table with the gateway's reader.
func (m *commitMatrix) rows(table string) []string {
	m.t.Helper()
	tr, err := m.p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: m.ns, Table: table, RawParquet: true})
	m.must(err)
	defer tr.Close()
	return partRows(readParts(m.t, tr)...)
}

func eventRows(t *testing.T, events []partitionEvent) []string {
	t.Helper()
	return partRows(summarize(t, "want", []arrow.RecordBatch{partitionBatch(events)}))
}

// partRows returns the rows of parts with all their values, sorted.
func partRows(parts ...partSummary) (rows []string) {
	for _, p := range parts {
		for i := range int(p.rows) {
			row := make([]any, len(p.cols))
			for c := range p.cols {
				row[c] = p.cols[c][i]
			}
			rows = append(rows, fmt.Sprintf("%v", row))
		}
	}
	slices.Sort(rows)
	return rows
}

// commitGate is a proxy before Lakekeeper that keeps back commits, which the
// gateway has sent by then, or loses their answers.
type commitGate struct {
	port    int
	arrived chan string // the table of each commit kept back

	mu      sync.Mutex
	hold    int           // how many of the next commits are kept back
	resume  chan struct{} // until it is closed
	lose    func(w http.ResponseWriter)
	lostFor map[string]bool // tables the answer of one commit was lost for
}

func newCommitGate(t *testing.T, fx *fixture) *commitGate {
	t.Helper()
	to, err := url.Parse(fx.lakekeeperBase())
	if err != nil {
		t.Fatal(err)
	}
	g := &commitGate{arrived: make(chan string, 16), lostFor: map[string]bool{}}
	proxy := httputil.NewSingleHostReverseProxy(to)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m := tablePath.FindStringSubmatch(r.URL.Path)
		if m == nil || r.Method != http.MethodPost {
			proxy.ServeHTTP(w, r)
			return
		}
		g.mu.Lock()
		resume, lose := g.resume, g.lose
		if g.hold > 0 {
			g.hold--
		} else {
			resume = nil
		}
		g.mu.Unlock()
		if resume != nil {
			g.arrived <- m[2]
			<-resume
		}
		if lose == nil {
			proxy.ServeHTTP(w, r)
			return
		}
		answer := httptest.NewRecorder()
		proxy.ServeHTTP(answer, r)
		g.mu.Lock()
		lost := answer.Code == http.StatusOK && !g.lostFor[m[2]]
		if lost {
			g.lostFor[m[2]] = true
		}
		g.mu.Unlock()
		if lost {
			lose(w)
			return
		}
		for k, v := range answer.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(answer.Code)
		w.Write(answer.Body.Bytes()) //nolint:errcheck
	}))
	t.Cleanup(srv.Close)
	g.port = srv.Listener.Addr().(*net.TCPAddr).Port
	return g
}

// keep keeps the next n commits back until release is called.
func (g *commitGate) keep(n int) (release func()) {
	resume := make(chan struct{})
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hold, g.resume = n, resume
	return sync.OnceFunc(func() { close(resume) })
}

// wait waits until n commits are kept back.
func (g *commitGate) wait(t *testing.T, n int) {
	t.Helper()
	for i := range n {
		select {
		case <-g.arrived:
		case <-time.After(time.Minute):
			t.Fatalf("%d commits reached the catalog, want %d", i, n)
		}
	}
}

func recoveryName(retry bool) string {
	if retry {
		return "retry"
	}
	return "next-run"
}

// TestIntegrationMatrixStops: the gateway dies around the commit, also right
// after the catalog made one and before it knew, and a retry of the pod or the
// next run goes on. Rows that arrived in between are read after that.
func TestIntegrationMatrixStops(t *testing.T) {
	for _, mode := range matrixModes {
		for _, stop := range []stopPoint{stopPrepareRequest, stopPrepareResponse, stopAfterTable(1), stopBeforeTable(2),
			stopAfterTable(2), stopCompleteRequest, stopCompleteResponse} {
			for _, retry := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/%s", mode, stop, recoveryName(retry)), func(t *testing.T) {
					m := newCommitMatrix(t, mode)
					m.add("events", 1, 2)
					first := m.newRun()
					m.loadAll(first, 1, 2)

					m.add("events", 3, 4)
					to := m.snapshot("events")
					run := m.newRun(first)
					m.stop(run, stop, true, 3, 4)
					m.add("events", 5, 6)

					if stop == stopPrepareRequest { // nothing was decided: the component loads again
						if !retry {
							run = m.newRun(run)
						}
						m.loadAll(run, 3, 4, 5, 6)
						return
					}
					next, srv := m.recover(run, retry)
					m.loaded(run, to, 3, 4)
					m.check()
					if retry {
						next = m.newRun(run)
						srv = m.boot(next, stopPoint{})
					}
					m.load(srv, true, 5, 6)
					m.commit(srv)
					m.loaded(next, m.snapshot("events"), 5, 6)
					m.check()
				})
			}
		}
	}
}

// TestIntegrationMatrixLostAnswer: the catalog makes a commit, and the gateway,
// which lives on, does not get the answer.
func TestIntegrationMatrixLostAnswer(t *testing.T) {
	for _, mode := range matrixModes {
		for name, lose := range map[string]func(http.ResponseWriter){
			"http-502":        func(w http.ResponseWriter) { http.Error(w, "lost", http.StatusBadGateway) },
			"connection-lost": func(http.ResponseWriter) { panic(http.ErrAbortHandler) },
		} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				m := newCommitMatrix(t, mode)
				m.add("events", 1, 2)
				first := m.newRun()
				m.loadAll(first, 1, 2)

				m.add("events", 3, 4)
				run := m.newRun(first)
				srv := m.boot(run, stopPoint{})
				m.load(srv, true, 3, 4)
				m.gate.lose = lose
				resp, err := srv.Commit(context.Background(), &pb.CommitRequest{})
				m.must(err)
				if len(m.gate.lostFor) != 2 {
					t.Fatalf("answers lost for %v, want both tables", m.gate.lostFor)
				}
				t.Logf("Commit = %+v", resp)
				if name == "http-502" && !resp.Success {
					t.Errorf("Commit = %+v, want the commits found", resp)
				}
				m.alreadyCommitted(run) // after it is carried out, if the Commit failed
				m.loaded(run, m.snapshot("events"), 3, 4)
				m.check()

				m.add("events", 5, 6)
				m.loadAll(m.newRun(run), 5, 6)
			})
		}
	}
}

// TestIntegrationMatrixCommittedRetry: the pod is started again after its commit
// completed.
func TestIntegrationMatrixCommittedRetry(t *testing.T) {
	for _, mode := range matrixModes {
		t.Run(mode, func(t *testing.T) {
			m := newCommitMatrix(t, mode)
			m.add("events", 1, 2)
			run := m.newRun()
			m.loadAll(run, 1, 2)
			m.add("events", 3, 4)
			for range 2 {
				m.alreadyCommitted(run)
				m.check()
			}
			m.loadAll(m.newRun(run), 3, 4)
		})
	}
}

// TestIntegrationMatrixStaleGateway: gateway A stalls in its commit while
// another writer appends rows to its tables, and in most cases gateway B carries
// the commit out before that. A goes on in the end. An empty load replaces with
// no rows.
func TestIntegrationMatrixStaleGateway(t *testing.T) {
	const empty = "empty-replace"
	for _, name := range append(slices.Clone(matrixModes), empty) {
		for _, stall := range []string{
			"prepare", // the answer to its prepare is late
			"check",   // so are the ones that it may commit
			"commit",  // its commits are, on their way to the catalog
			"race",    // they get there together with B's
			"append",  // they get there after the other writer's, and there is no B
		} {
			for _, seeded := range []bool{true, false} { // else the tables never had a snapshot
				retry := seeded // B, else it is the next run
				t.Run(fmt.Sprintf("%s/%s/seeded=%v", name, stall, seeded), func(t *testing.T) {
					mode, ids := name, []int64{3, 4}
					if name == empty {
						mode, ids = iospec.WriteModeReplace, nil
					}
					m := newCommitMatrix(t, mode)
					run := m.newRun()
					if seeded {
						m.add("events", 1, 2)
						m.loadAll(run, 1, 2)
						run = m.newRun(run)
					} else if name == empty {
						m.create("a")
						m.create("b")
					}
					m.add("events", 3, 4)
					to := m.snapshot("events")

					release := func() {}
					stalled := make(chan string, 16)
					switch stall {
					case "prepare", "check":
						resume := make(chan struct{})
						release = sync.OnceFunc(func() { close(resume) })
						m.hold = func(op string) {
							if op == stall {
								stalled <- op
								<-resume
							}
						}
					case "race":
						release = m.gate.keep(4)
					default:
						release = m.gate.keep(2)
					}
					defer release()
					a := m.boot(run, stopPoint{})
					m.hold = nil
					m.load(a, name != empty, 3, 4)
					done := make(chan string, 1)
					go func() {
						resp, err := a.Commit(context.Background(), &pb.CommitRequest{})
						done <- fmt.Sprintf("%+v, %v", resp, err)
					}()
					if calls := map[string]int{"prepare": 1, "check": 2}[stall]; calls == 0 {
						m.gate.wait(t, 2)
					} else {
						for range calls {
							select {
							case <-stalled:
							case got := <-done:
								t.Fatalf("A did not stall: %s", got)
							}
						}
					}

					last := run
					bootB := func() error {
						_, err := m.gateway(last, stopPoint{}, m.outputs...)
						if !retry {
							return err
						}
						if !datagateway.IsAlreadyCommitted(err) {
							return fmt.Errorf("the retry of the pod got: %v", err)
						}
						return nil
					}
					if !retry && stall != "append" {
						last = m.newRun(run)
					}
					switch stall {
					case "append":
						m.foreignAppend(103, 104)
						release()
						got := <-done
						if !strings.Contains(got, "success:true") {
							t.Errorf("A: %s", got)
						}
						m.loaded(run, to, ids...)
					case "race":
						b := make(chan error, 1)
						go func() { b <- bootB() }()
						m.gate.wait(t, 2)
						release()
						m.must(<-b)
						t.Logf("A: %s", <-done) // by who was first, it fails: its epoch ended
						m.loaded(run, to, ids...)
						m.foreignAppend(103, 104)
					default:
						m.must(bootB())
						m.loaded(run, to, ids...)
						m.foreignAppend(103, 104)
						m.check()
						release()
						if got := <-done; !strings.Contains(got, "success:true") {
							t.Errorf("A: %s", got)
						}
					}
					m.check()

					m.add("events", 5, 6)
					m.loadAll(m.newRun(last), 5, 6)
				})
			}
		}
	}
}

// TestIntegrationMatrixTwoRecoveries: two gateways carry the same commit out,
// and the commits of both are at the catalog at once.
func TestIntegrationMatrixTwoRecoveries(t *testing.T) {
	for _, mode := range matrixModes {
		for stop, left := range map[stopPoint]int{stopPrepareResponse: 2, stopAfterTable(1): 1} {
			for _, retry := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/%s", mode, stop, recoveryName(retry)), func(t *testing.T) {
					m := newCommitMatrix(t, mode)
					m.add("events", 1, 2)
					first := m.newRun()
					m.loadAll(first, 1, 2)
					m.add("events", 3, 4)
					run := m.newRun(first)
					m.stop(run, stop, true, 3, 4)

					last := run
					if !retry {
						last = m.newRun(run)
					}
					release := m.gate.keep(2 * left)
					defer release()
					var ends [2]chan error
					for i := range ends {
						ends[i] = make(chan error, 1)
						go func() {
							_, err := m.gateway(last, stopPoint{}, m.outputs...)
							ends[i] <- err
						}()
						m.gate.wait(t, left) // the second begins after the first asked whether it may commit
					}
					release()
					for i, end := range ends {
						err := <-end
						ok := err == nil && !retry || retry && datagateway.IsAlreadyCommitted(err)
						// The second one's begin ended the epoch of the first.
						if !ok && (i == 1 || commitproto.KindOf(err) != commitproto.KindStaleEpoch) {
							t.Errorf("gateway %d: %v", i+1, err)
						}
					}
					m.loaded(run, m.snapshot("events"), 3, 4)
					m.check()

					m.add("events", 5, 6)
					m.loadAll(m.newRun(last), 5, 6)
				})
			}
		}
	}
}

// TestIntegrationMatrixEmptyIncrements: runs with and without new rows follow
// each other. An append and a replace_partitions without rows change nothing, a
// replace empties the tables the component opened a writer for, and only those.
// The checkpoint moves over a snapshot without new rows.
func TestIntegrationMatrixEmptyIncrements(t *testing.T) {
	for _, mode := range matrixModes {
		for _, tc := range []struct {
			stop  stopPoint // of the second empty load
			retry bool
		}{{}, {stopPrepareResponse, true}, {stopCompleteRequest, false}} {
			name := mode + "/no-stop"
			if tc.stop != (stopPoint{}) {
				name = fmt.Sprintf("%s/%s/%s", mode, tc.stop, recoveryName(tc.retry))
			}
			t.Run(name, func(t *testing.T) {
				m := newCommitMatrix(t, mode)
				m.add("events", 1)
				m.add("events", 2)
				run := m.newRun()
				m.loadAll(run, 1, 2)

				run = m.newRun(run)
				m.loadAll(run) // the input did not change
				if m.want["a"] == nil != (mode == iospec.WriteModeReplace) {
					t.Fatalf("the model holds %v", m.want)
				}

				m.compact("events") // a new snapshot, no new rows
				if to := m.snapshot("events"); to == m.from {
					t.Fatal("the compaction made no snapshot")
				}
				run = m.newRun(run)
				if tc.stop == (stopPoint{}) {
					m.loadAll(run)
				} else {
					m.stop(run, tc.stop, true)
					next, _ := m.recover(run, tc.retry)
					m.loaded(run, m.snapshot("events"))
					m.check()
					run = next
				}

				m.add("events", 3, 4)
				run = m.newRun(run)
				m.loadAll(run, 3, 4)

				run = m.newRun(run)
				srv := m.boot(run, stopPoint{}) // opens no writer
				m.read(srv, "events", m.from, false)
				m.commit(srv)
				m.runs = append(m.runs, run)
				m.check()

				m.add("events", 5, 6)
				m.loadAll(m.newRun(run), 5, 6)
			})
		}
	}
}
