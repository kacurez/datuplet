//go:build integration

package goplane

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	pipelinelk "github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

// The other half of the failure-injection matrix: commits that cannot be carried
// out end blocked with nothing advanced, until an operator abandons them, and
// failures that pass do not block.

// stoppedLoad is a matrix whose second run died with its commit recorded: the
// tables before the stop point's have it, the others do not.
type stoppedLoad struct {
	*commitMatrix
	first, run uuid.UUID
	landed     int // of the tables a and b, in this order
	intent     uuid.UUID
}

func newStoppedLoad(t *testing.T, mode string, stop stopPoint, outputs func([]iospec.Output)) *stoppedLoad {
	t.Helper()
	m := &stoppedLoad{commitMatrix: newCommitMatrix(t, mode)}
	if outputs != nil {
		outputs(m.outputs)
	}
	if stop.op == "after-table" {
		m.landed = stop.table
	}
	m.add("events", 1, 2)
	m.first = m.newRun()
	m.loadAll(m.first, 1, 2)
	m.add("events", 3, 4)
	m.run = m.newRun(m.first)
	m.stop(m.run, stop, true, 3, 4)
	m.intent = m.unresolved().IntentID
	return m
}

// isBlocked checks that the intent is blocked for reason, and that nothing
// advanced: not the checkpoint, not the state's version, no commit is recorded,
// and each table has what had landed before and no more.
func (m *stoppedLoad) isBlocked(reason string) {
	m.t.Helper()
	ctx := context.Background()
	in := m.unresolved()
	if in == nil || !in.Blocked || in.IntentID != m.intent || in.RunID != m.run || !strings.Contains(in.BlockedReason, reason) {
		m.t.Fatalf("intent = %+v, want %s of run %s blocked with %q", in, m.intent, m.run, reason)
	}
	m.checkpoints(map[string]int64{"events": m.from})
	var version, records int64
	m.must(m.db.QueryRow(ctx, "SELECT version FROM component_state WHERE pipeline_id = $1", m.pipeline).Scan(&version))
	m.must(m.db.QueryRow(ctx, "SELECT count(*) FROM component_commits WHERE run_id <> $1", m.first).Scan(&records))
	if version != 1 || records != 0 {
		m.t.Errorf("version %d and %d records of later commits, want 1 and 0", version, records)
	}
	cat, err := m.r.Catalog(ctx)
	m.must(err)
	for i, table := range []string{"a", "b"} {
		tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier(m.ns, table))
		if err != nil {
			if i < m.landed {
				m.t.Fatalf("%s: %v", table, err)
			}
			continue // dropped
		}
		want := 0
		if i < m.landed {
			want = 1
		}
		if n := snapshotsWith(tbl, "datuplet.run-id", m.run.String()); n != want {
			m.t.Errorf("%s has %d commits of the stopped run, want %d", table, n, want)
		}
	}
}

// records counts the commits recorded for a run.
func (m *stoppedLoad) records(run uuid.UUID) (n int) {
	m.t.Helper()
	m.must(m.db.QueryRow(context.Background(), "SELECT count(*) FROM component_commits WHERE run_id = $1", run).Scan(&n))
	return n
}

// rowsAre compares a table with the events of the input rows ids.
func (m *commitMatrix) rowsAre(table string, ids ...int64) {
	m.t.Helper()
	if got, want := m.rows(table), eventRows(m.t, m.events(table, ids...)); !slices.Equal(got, want) {
		m.t.Errorf("%s holds\n%s\nwant\n%s", table, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// refused checks that a gateway of run does not start, with the message the
// user gets, and returns the error.
func (m *stoppedLoad) refused(run uuid.UUID, reason string) error {
	m.t.Helper()
	_, err := m.gateway(run, stopPoint{}, m.outputs...)
	const hint = "datuplet pipeline state daily --component loader --abandon"
	if err == nil || !strings.Contains(err.Error(), hint) {
		m.t.Fatalf("the gateway got %v, want a refusal with %q", err, hint)
	}
	// The recovery that blocks names the reason too, and so do later begins.
	if !strings.Contains(err.Error(), reason) {
		m.t.Errorf("the refusal %q does not say %q", err, reason)
	}
	return err
}

func (m *stoppedLoad) catalog() catalog.Catalog {
	m.t.Helper()
	cat, err := m.r.Catalog(context.Background())
	m.must(err)
	return cat
}

func (m *stoppedLoad) drop(table string) {
	m.t.Helper()
	m.must(m.catalog().DropTable(context.Background(), catalog.ToIdentifier(m.ns, table)))
}

// change makes another client's metadata change to a table.
func (m *stoppedLoad) change(table string, to func(*icebergtable.Transaction) error) {
	m.t.Helper()
	txn := loadLK(m.t, m.r, m.ns, table).NewTransaction()
	m.must(to(txn))
	_, err := txn.Commit(context.Background())
	m.must(err)
}

// removeFile deletes the first data file the intent names for its n-th table.
func (m *stoppedLoad) removeFile(n int) {
	m.t.Helper()
	path := m.unresolved().Intent.Tables[n].Files[0].Path
	key := strings.TrimPrefix(path, "s3://"+storeBucket+"/")
	m.must(m.fx.storeCore(m.t).RemoveObject(context.Background(), storeBucket, key, minio.RemoveObjectOptions{}))
}

func addPartition(column string, transform iceberg.Transform) func(*icebergtable.Transaction) error {
	return func(txn *icebergtable.Transaction) error {
		return txn.UpdateSpec(true).AddField(column, transform, "").Commit()
	}
}

var blockingChanges = []struct {
	name, mode string
	stop       stopPoint
	outputs    func([]iospec.Output)
	change     func(m *stoppedLoad) // of table b
	reason     string
}{
	{name: "dropped-nothing-landed", mode: "append", stop: stopPrepareResponse, reason: "was dropped",
		change: func(m *stoppedLoad) { m.drop("a"); m.drop("b") }},
	{name: "dropped", mode: "append", stop: stopAfterTable(1), reason: "was dropped",
		change: func(m *stoppedLoad) { m.drop("b") }},
	{name: "recreated", mode: "append", stop: stopAfterTable(1), reason: "dropped and created again",
		change: func(m *stoppedLoad) { m.drop("b"); m.create("b") }},
	{name: "partitioned", mode: "append", stop: stopAfterTable(1), reason: "partition spec changed",
		change: func(m *stoppedLoad) { m.change("b", addPartition("name", iceberg.IdentityTransform{})) }},
	{name: "repartitioned", mode: "replace_partitions", stop: stopAfterTable(1), reason: "partition spec changed",
		change: func(m *stoppedLoad) { m.change("b", addPartition("ts", iceberg.DayTransform{})) }},
	// Only a declared order is checked, and a replace puts it back.
	{name: "sort-order", mode: "append", stop: stopAfterTable(1), reason: "sort order changed",
		outputs: func(o []iospec.Output) { o[1].ClusterBy = []string{"id"} },
		change: func(m *stoppedLoad) {
			order, err := icebergtable.NewSortOrder(2, []icebergtable.SortField{{SourceIDs: []int{2},
				Transform: iceberg.IdentityTransform{}, Direction: icebergtable.SortDESC, NullOrder: icebergtable.NullsLast}})
			m.must(err)
			m.change("b", func(txn *icebergtable.Transaction) error { return txn.ReplaceSortOrder(order) })
		}},
	{name: "schema", mode: "append", stop: stopAfterTable(1), reason: "schema",
		change: func(m *stoppedLoad) {
			m.change("b", func(txn *icebergtable.Transaction) error {
				return txn.UpdateSchema(true, false).AddColumn([]string{"added"}, iceberg.PrimitiveTypes.String, "", false, nil).Commit()
			})
		}},
	{name: "file-deleted", mode: "append", stop: stopAfterTable(1), reason: "is gone",
		change: func(m *stoppedLoad) { m.removeFile(1) }},
	{name: "file-deleted-replace", mode: "replace", stop: stopAfterTable(1), reason: "is gone",
		change: func(m *stoppedLoad) { m.removeFile(1) }},
}

// TestIntegrationBlockedIntents: what another client changes under a recorded
// commit blocks it, whether a retry of the pod or the next run recovers it.
func TestIntegrationBlockedIntents(t *testing.T) {
	for _, tc := range blockingChanges {
		for _, retry := range []bool{true, false} {
			t.Run(tc.name+"/"+recoveryName(retry), func(t *testing.T) {
				m := newStoppedLoad(t, tc.mode, tc.stop, tc.outputs)
				tc.change(m)

				run := m.run
				if !retry {
					run = m.newRun(m.run)
				}
				m.refused(run, tc.reason)
				m.isBlocked(tc.reason)

				if err := m.refused(m.newRun(run), tc.reason); commitproto.KindOf(err) != commitproto.KindIntentBlocked {
					t.Errorf("the next run: %v, want %s", err, commitproto.KindIntentBlocked)
				}
				m.isBlocked(tc.reason)

				// What had landed is still there, and only that.
				switch {
				case m.landed == 0:
				case tc.mode == iospec.WriteModeReplace:
					m.rowsAre("a", 3, 4)
					m.rowsAre("b", 1, 2)
				case tc.mode == iospec.WriteModeReplacePartitions:
					m.rowsAre("a", 1, 3, 4) // 3 and 4 replaced the partition of 2
				default:
					m.rowsAre("a", 1, 2, 3, 4)
				}
			})
		}
	}
}

// operator calls the pipeline state routes as a user with data_admin, with the
// catalog probe that pipeline-api uses.
type operator struct {
	t   *testing.T
	url string
}

type oneUser struct{ user *store.User }

func (o oneUser) UserFor(http.ResponseWriter, *http.Request) (*store.User, bool, error) {
	return o.user, true, nil
}
func (oneUser) Mode() string        { return "test" }
func (oneUser) SupportsLogin() bool { return false }

func (m *stoppedLoad) operator() operator {
	m.t.Helper()
	user := &store.User{ID: uuid.New()}
	fga := authztest.New()
	for _, relation := range []string{"data_admin", "describe_effective"} {
		fga.Allow(authz.UserObject(user.ID.String()).String(), relation, authz.ProjectObject(m.fx.projectID))
	}
	probe := apihttp.NewCatalogCommitProbe(m.fx.catalogURL(),
		func(context.Context) (string, error) { return dummyCatalogJWT, nil },
		func(context.Context, string) (pipelinelk.Warehouse, error) {
			return pipelinelk.Warehouse{Name: m.fx.warehouseName}, nil
		})
	srv := httptest.NewServer(apihttp.NewServer(m.db).
		WithUserResolver(oneUser{user}).
		WithAuthorizer(fga).
		WithProjectReader(apihttp.NewPgxProjectReader(m.db, fga)).
		WithCommitProbe(probe).
		Handler())
	m.t.Cleanup(srv.Close)
	return operator{m.t, srv.URL + "/api/v1/projects/" + m.project.String() + "/pipelines/daily/state"}
}

// post sends a state change, or a GET without a body, decodes a 200 into dst and
// returns the status and the answer.
func (o operator) post(suffix, body string, dst any) (int, string) {
	o.t.Helper()
	var resp *http.Response
	var err error
	if body == "" {
		resp, err = http.Get(o.url + suffix)
	} else {
		resp, err = http.Post(o.url+suffix, "application/json", strings.NewReader(body))
	}
	if err != nil {
		o.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		o.t.Fatal(err)
	}
	if resp.StatusCode == http.StatusOK && dst != nil {
		if err := json.Unmarshal(out, dst); err != nil {
			o.t.Fatalf("%s: %v", out, err)
		}
	}
	return resp.StatusCode, string(out)
}

// TestIntegrationAbandon: an operator drops a blocked commit once its runs are
// quiet. The answer says what became of each table, nothing advances, and the
// next run reads the same input again; a reset has the one after read it all.
func TestIntegrationAbandon(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(m *stoppedLoad)
		reason string
		bIs    string // what abandon says of table b
	}{
		{"file-deleted", func(m *stoppedLoad) { m.removeFile(1) }, "is gone", apihttp.TableNotCommitted},
		// A dropped table cannot be asked about.
		{"dropped", func(m *stoppedLoad) { m.drop("b") }, "was dropped", apihttp.TableUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			m := newStoppedLoad(t, iospec.WriteModeAppend, stopAfterTable(1), nil)
			tc.change(m)
			recovering := m.newRun(m.run)
			m.refused(recovering, tc.reason)
			m.isBlocked(tc.reason)
			op := m.operator()

			var state struct {
				Components []struct {
					Unresolved *struct {
						State, Reason string
						Tables        []string
					}
				}
			}
			op.post("", "", &state)
			if len(state.Components) != 1 || state.Components[0].Unresolved == nil {
				t.Fatalf("state = %+v", state)
			}
			if u := state.Components[0].Unresolved; u.State != "blocked" || !strings.Contains(u.Reason, tc.reason) || !slices.Equal(u.Tables, m.names()) {
				t.Errorf("unresolved = %+v", u)
			}

			const abandon = `{"component":"loader"}`
			if status, out := op.post("/reset", `{"all":true}`, nil); status != http.StatusConflict {
				t.Errorf("reset before abandon: %d %s", status, out)
			}
			if status, out := op.post("/abandon", abandon, nil); status != http.StatusConflict {
				t.Errorf("abandon while the run is unfinished: %d %s", status, out)
			}
			// As a trigger records the runs' grants, which the reaper drops once
			// their pods are gone.
			runs := []uuid.UUID{m.run, recovering}
			for _, run := range runs {
				m.must(store.RecordRunTuples(ctx, m.db, run, []authz.Tuple{{
					User: authz.UserObject(run.String()).String(), Relation: "create", Object: authz.ProjectObject(m.fx.projectID)}}))
				_, err := store.UpdateRunPhase(ctx, m.db, run, store.UpdateRunPhaseOpts{Phase: "Failed"})
				m.must(err)
			}
			if status, out := op.post("/abandon", abandon, nil); status != http.StatusConflict || !strings.Contains(out, "try again") {
				t.Errorf("abandon before the grants are gone: %d %s", status, out)
			}
			m.isBlocked(tc.reason)
			for _, run := range runs {
				m.must(store.DeleteRunTuples(ctx, m.db, run))
			}

			var got struct {
				RunID   uuid.UUID              `json:"run_id"`
				State   string                 `json:"state"`
				Tables  []apihttp.TableOutcome `json:"tables"`
				Warning string                 `json:"warning"`
			}
			if status, out := op.post("/abandon", abandon, &got); status != http.StatusOK {
				t.Fatalf("abandon: %d %s", status, out)
			}
			landed := loadLK(t, m.r, m.ns, "a").CurrentSnapshot().SnapshotID
			want := []apihttp.TableOutcome{
				{Table: m.ns + ".a", Mode: "append", Status: apihttp.TableCommitted, SnapshotID: landed},
				{Table: m.ns + ".b", Mode: "append", Status: tc.bIs},
			}
			if got.RunID != m.run || got.State != "blocked" || !slices.Equal(got.Tables, want) || got.Warning == "" {
				t.Errorf("abandon = %+v, want %+v", got, want)
			}
			if in := m.unresolved(); in != nil {
				t.Errorf("unresolved %+v", in)
			}
			m.checkpoints(map[string]int64{"events": m.from})
			if n := m.records(m.run); n != 0 {
				t.Errorf("%d records of the abandoned commit", n)
			}

			// The next run reads the input of the abandoned commit again. Table
			// a, which had it, gets it twice.
			to := m.snapshot("events")
			next := m.newRun(recovering)
			srv := m.boot(next, stopPoint{})
			m.load(srv, true, 3, 4)
			m.commit(srv)
			m.from = to
			m.checkpoints(map[string]int64{"events": to})
			m.rowsAre("a", 1, 2, 3, 4, 3, 4)
			if tc.bIs == apihttp.TableUnknown {
				m.rowsAre("b", 3, 4) // created anew
			} else {
				m.rowsAre("b", 1, 2, 3, 4)
			}

			m.newRun(next)
			if status, out := op.post("/reset", `{"component":"loader"}`, nil); status != http.StatusOK {
				t.Fatalf("reset: %d %s", status, out)
			}
			m.from = 0
			m.checkpoints(map[string]int64{})
			srv = m.boot(m.newRun(), stopPoint{})
			m.load(srv, true, 1, 2, 3, 4)
			m.commit(srv)
			m.checkpoints(map[string]int64{"events": to})
		})
	}
}

// outage stands between the gateways and Lakekeeper. While fault is set, it
// fails requests to tables, or gives out a storage that does not work.
type outage struct {
	fault atomic.Value // "", "load-503", "commit-503", "storage-503" or "storage-hang"
	hits  atomic.Int32
}

func (o *outage) on(fault string) { o.fault.Store(fault); o.hits.Store(0) }

// start puts the outage into the way of the gateways started from then on.
func (o *outage) start(m *commitMatrix) {
	t := m.t
	t.Helper()
	o.on("")
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.hits.Add(1)
		if o.fault.Load() == "storage-hang" {
			// Without the body read, a client that gives up goes unnoticed.
			io.Copy(io.Discard, r.Body) //nolint:errcheck
			<-r.Context().Done()
			return
		}
		http.Error(w, "out", http.StatusServiceUnavailable)
	}))
	t.Cleanup(func() {
		storage.CloseClientConnections()
		storage.Close()
	})
	to, err := url.Parse(m.fx.lakekeeperBase())
	m.must(err)
	endpoint := m.fx.storeEndpoint()
	proxy := httputil.NewSingleHostReverseProxy(to)
	proxy.ModifyResponse = func(resp *http.Response) error {
		if fault, _ := o.fault.Load().(string); !strings.HasPrefix(fault, "storage-") {
			return nil
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		body = bytes.ReplaceAll(body, []byte(endpoint), []byte(storage.URL))
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		resp.Header.Set("Content-Length", strconv.Itoa(len(body)))
		return nil
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fault := o.fault.Load()
		if tablePath.MatchString(r.URL.Path) &&
			(fault == "load-503" && r.Method == http.MethodGet || fault == "commit-503" && r.Method == http.MethodPost) {
			o.hits.Add(1)
			http.Error(w, "out", http.StatusServiceUnavailable)
			return
		}
		r.Header.Del("Accept-Encoding") // the body is edited as text
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	through := *m.fx
	through.lkPort = srv.Listener.Addr().(*net.TCPAddr).Port
	m.fx = &through
}

// TestIntegrationRecoveryOutage: a catalog or storage that does not work during a
// recovery leaves the intent prepared, and a later attempt completes it.
func TestIntegrationRecoveryOutage(t *testing.T) {
	for _, fault := range []string{"load-503", "commit-503", "storage-503", "storage-hang"} {
		for _, retry := range []bool{true, false} {
			if fault == "storage-hang" && !retry { // it takes the commit timeout
				continue
			}
			t.Run(fault+"/"+recoveryName(retry), func(t *testing.T) {
				if fault == "storage-hang" {
					t.Setenv("DATUPLET_GATEWAY_COMMIT_TIMEOUT", "10s")
				}
				m := newStoppedLoad(t, iospec.WriteModeAppend, stopAfterTable(1), nil)
				o := &outage{}
				o.start(m.commitMatrix)
				to := m.snapshot("events")
				run := m.run
				if !retry {
					run = m.newRun(m.run)
				}

				o.on(fault)
				_, err := m.gateway(run, stopPoint{}, m.outputs...)
				if o.hits.Load() == 0 {
					t.Fatalf("the fault was not hit; the gateway got %v", err)
				}
				o.on("")
				if err == nil || datagateway.IsAlreadyCommitted(err) || strings.Contains(err.Error(), "--abandon") {
					t.Fatalf("the gateway got %v, want a failure that passes", err)
				}
				if in := m.unresolved(); in == nil || in.Blocked || in.IntentID != m.intent {
					t.Fatalf("intent = %+v, want %s prepared; the gateway got %v", in, m.intent, err)
				}
				m.checkpoints(map[string]int64{"events": m.from})
				if first, stopped := m.records(m.first), m.records(m.run); first != 1 || stopped != 0 {
					t.Errorf("%d records of the first run and %d of the stopped one, want 1 and 0", first, stopped)
				}

				m.add("events", 5, 6)
				next, srv := m.recover(run, retry)
				m.loaded(m.run, to, 3, 4)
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
