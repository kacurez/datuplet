//go:build integration

package goplane

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipelineapi/auth"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

// What an upsert does among other write modes, commits of others, dead gateways
// and maintenance, for both strategies. Not here, because other tests have it: a
// foreign append and a compaction that commit before a planned upsert
// (TestIntegrationUpsert, TestIntegrationCopyOnWrite,
// TestIntegrationCompactRacesUpsert), and the limits (TestIntegrationUpsertRefusals).

// partitionFiles returns the live data and delete files of a table by partition.
func (f *upsertFlow) partitionFiles(tbl string) map[string][]string {
	f.t.Helper()
	ctx := context.Background()
	tb := f.table(tbl)
	fs, err := tb.FS(ctx)
	f.must(err)
	manifests, err := tb.CurrentSnapshot().Manifests(fs)
	f.must(err)
	out := map[string][]string{}
	for _, m := range manifests {
		for e, err := range m.Entries(fs, true) {
			f.must(err)
			part := fmt.Sprint(e.DataFile().Partition())
			out[part] = append(out[part], fmt.Sprintf("%v %s", e.DataFile().ContentType(), e.DataFile().FilePath()))
			slices.Sort(out[part])
		}
	}
	return out
}

// TestIntegrationUpsertAmongModes: the other write modes on upserted tables, and
// upserts after them, also after a replace that changed the layout.
func TestIntegrationUpsertAmongModes(t *testing.T) {
	duck := newDuckDB(t)
	eachUpsert(t, func(t *testing.T, version, strategy string) {
		f := newUpsertFlow(t, version, strategy)
		f.duck = duck
		mode := func(mode string) {
			for i := range f.outputs {
				f.outputs[i].Write = &iospec.Write{Mode: mode}
			}
		}
		upsert := func(flat, parts []string) {
			f.outputs[0].Write = &iospec.Write{Mode: iospec.WriteModeUpsert, Key: flat, Strategy: strategy}
			f.outputs[1].Write = &iospec.Write{Mode: iospec.WriteModeUpsert, Key: parts, Strategy: strategy}
		}

		f.load("one", 0, 1, 2, 3, 4, 5, 6, 7, 8)
		f.load("two", 0, 1, 2) // one of each day
		f.scan("upserts")

		mode(iospec.WriteModeReplacePartitions)
		f.tables = []string{"parts"}
		before := f.partitionFiles("parts")
		f.load("days", 1, 31) // 4 and 7 are of the same day
		f.check("replace_partitions")
		var changed []string
		after := f.partitionFiles("parts")
		for part, files := range after {
			if !slices.Equal(files, before[part]) {
				changed = append(changed, part)
				if len(files) != 1 {
					t.Errorf("the replaced partition has %v", files)
				}
			}
		}
		if len(before) != 3 || len(after) != 3 || len(changed) != 1 {
			t.Errorf("replace_partitions of one day changed %v:\n%v\nto\n%v", changed, before, after)
		}
		f.tables = upsertTables

		mode(iospec.WriteModeAppend)
		f.load("again", 1, 2, 40) // 1 and 2 are there twice now
		f.scan("append")
		upsert([]string{"id"}, []string{"id", "ts"})
		f.load("once", 1, 2, 41)
		f.check("upsert of appended keys")

		// flat gets partitions and parts gets others, by a part of its key only.
		mode(iospec.WriteModeReplace)
		f.outputs[0].PartitionBy = f.outputs[1].PartitionBy
		f.outputs[1].PartitionBy = []iospec.PartitionField{{Column: "id", Transform: "bucket[2]"}}
		f.load("replaced", 1, 2, 3, 50)
		f.check("replace")
		f.noDeletes("replace")
		for tbl, column := range map[string]int{"flat": 3, "parts": 1} {
			if spec := f.table(tbl).Spec(); spec.NumFields() != 1 || spec.Field(0).SourceIDs[0] != column {
				t.Errorf("%s has the partition spec %v, want one by column %d", tbl, spec, column)
			}
		}
		upsert([]string{"id", "ts"}, []string{"id"})
		f.load("after", 0, 2, 3, 51)
		f.check("upsert into the new layout")
		f.compact("compaction")
		f.check("compaction")
	})
}

// anotherPipeline returns the harness of another pipeline of the project, whose
// component of the same name writes to flat and parts.
func (f *upsertFlow) anotherPipeline(name string) *commitHarness {
	h := f.commitHarness
	h.t.Helper()
	other := *h
	doc := fmt.Sprintf(`{"name":%q,"stages":[{"name":"s","components":[{"name":%q,"component":"x:1","outputs":[{"table":"%s.flat"},{"table":"%[3]s.parts"}]}]}]}`, name, harnessComponent, f.ns)
	pipeline, err := store.CreatePipeline(context.Background(), h.db, h.project, name, "", []byte(doc))
	h.must(err)
	other.pipeline = pipeline.ID
	return &other
}

func withStrategy(outputs []iospec.Output, strategy string) []iospec.Output {
	outputs = slices.Clone(outputs)
	for i, out := range outputs {
		w := *out.Write
		w.Strategy = strategy
		outputs[i].Write = &w
	}
	return outputs
}

// commitAsync starts the Commit of a gateway and returns how to wait for its
// success.
func commitAsync(t *testing.T, srv *datagateway.ServerV2) (wait func()) {
	done := make(chan string, 1)
	go func() {
		resp, err := srv.Commit(context.Background(), &pb.CommitRequest{})
		done <- fmt.Sprintf("%+v, %v", resp, err)
	}()
	return func() {
		t.Helper()
		if got := <-done; !strings.Contains(got, "success:true") {
			t.Fatalf("Commit = %s", got)
		}
	}
}

// TestIntegrationUpsertsRace: of two pipelines that upsert the same keys at the
// same time, the one whose commit is later has the rows, and each key is there
// once. A compaction that a copy_on_write upsert overtakes changes nothing.
func TestIntegrationUpsertsRace(t *testing.T) {
	duck := newDuckDB(t)
	strategies := []string{iospec.StrategyEqualityDelete, iospec.StrategyCopyOnWrite}
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			f := newUpsertFlow(t, version, iospec.StrategyEqualityDelete)
			f.duck = duck
			f.load("seed", 1, 2, 3, 4, 5, 6)
			other := f.anotherPipeline("other")
			otherRun := other.newRun()
			id := int64(10)
			for _, a := range strategies {
				for _, b := range strategies {
					for _, together := range []bool{false, true} {
						if together && (version == "2" || a == iospec.StrategyCopyOnWrite && b == iospec.StrategyEqualityDelete) {
							continue // the other version, or order, has the case
						}
						name := fmt.Sprintf("%s and %s, together=%v", a, b, together)
						f.use(a)
						run := f.next()
						otherRun = other.newRun(otherRun)
						srvA := f.boot(run, stopPoint{})
						srvB, err := other.gateway(otherRun, stopPoint{}, withStrategy(f.outputs, b)...)
						f.must(err)
						f.upload(srvA, "a "+name, 1, 2, id, id+1)
						f.upload(srvB, "b "+name, 2, 3, id+1, id+2)

						// A's commits are planned and on their way. B's are made before
						// them, or reach the catalog together with them.
						held := 2
						if together {
							held = 4
						}
						release := f.gate.keep(held)
						waitA := commitAsync(t, srvA)
						f.gate.wait(t, 2)
						waitB := commitAsync(t, srvB)
						if together {
							f.gate.wait(t, 2)
						} else {
							waitB()
						}
						release()
						waitA()
						if together {
							waitB()
						}

						for _, tbl := range f.tables {
							at := map[string]int64{}
							for _, s := range f.table(tbl).Metadata().Snapshots() {
								at[s.Summary.Properties["datuplet.run-id"]] = s.SequenceNumber
							}
							seqA, seqB := at[run.String()], at[otherRun.String()]
							if seqA == 0 || seqB == 0 || !together && seqA < seqB {
								t.Fatalf("%s: %s: commits at %d and %d", name, tbl, seqA, seqB)
							}
							rowsA, rowsB := versions("a "+name, 1, 2, id, id+1), versions("b "+name, 2, 3, id+1, id+2)
							if seqA < seqB {
								rowsA, rowsB = rowsB, rowsA
							}
							f.rows[tbl] = written(iospec.WriteModeUpsert, written(iospec.WriteModeUpsert, f.rows[tbl], rowsB), rowsA)
						}
						f.scan(name)
						id += 3
					}
				}
			}

			f.use(iospec.StrategyCopyOnWrite)
			for _, tbl := range f.tables {
				step := "overtaken compaction of " + tbl
				hook := &commitHook{Catalog: f.cat, forward: true, before: func() { f.load(step, 2, 3, id) }}
				res, err := icebergjob.CompactTable(context.Background(), hook, catalog.ToIdentifier(f.ns, tbl), icebergjob.CompactOpts{MinInputFiles: 2}, nil, uuid.NewString())
				if err != nil || res.Status != icebergjob.CompactSuperseded || hook.commits != 1 {
					t.Fatalf("%s = %+v, %v after %d commits", step, res, err, hook.commits)
				}
				f.scan(step)
			}
			f.check("after the races")
			f.compact("compaction")
			f.check("compaction")
		})
	}
}

// upsertMatrix is a commitMatrix whose component upserts: the table a, clustered,
// and b, partitioned by day. Its rows have the name of their run's step.
type upsertMatrix struct {
	*commitMatrix
	strategy string
	other    *commitHarness // of a pipeline that upserts by the other strategy
	otherRun uuid.UUID
	readers  *upsertFlow
}

func newUpsertMatrix(t *testing.T, strategy string, duck *duckDB) *upsertMatrix {
	t.Helper()
	name := "um-" + uuid.NewString()[:8]
	m := &upsertMatrix{strategy: strategy, commitMatrix: &commitMatrix{mode: iospec.WriteModeUpsert, ns: name + "-out",
		want: map[string][]partitionEvent{}, incrementHarness: newIncrementHarness(t, name, readNew(name+"-src.events", ""))}}
	m.outputs = []iospec.Output{
		{Table: m.ns + ".a", ClusterBy: []string{"name"}, Write: &iospec.Write{Mode: iospec.WriteModeUpsert, Key: []string{"id"}, Strategy: strategy}},
		{Table: m.ns + ".b", PartitionBy: []iospec.PartitionField{{Column: "ts", Transform: "day"}},
			Write: &iospec.Write{Mode: iospec.WriteModeUpsert, Key: []string{"id", "ts"}, Strategy: strategy}},
	}
	for _, f := range iospec.ValidateComponent("matrix", m.inputs, m.outputs) {
		t.Fatalf("the component is not valid: %+v", f)
	}
	m.gate = newCommitGate(t, m.fx)
	m.other = newCommitHarness(t) // with a database of its own, for check
	m.otherRun = m.other.newRun()
	m.readers = &upsertFlow{upsertHarness: &upsertHarness{commitHarness: m.commitHarness, r: m.r, p: m.p, ns: m.ns},
		duck: duck, tables: []string{"a", "b"}, rows: m.want, kinds: map[string]int{}}
	return m
}

func (m *upsertMatrix) versions(table, name string, ids ...int64) []partitionEvent {
	rows := m.events(table, ids...)
	for i := range rows {
		rows[i].name = name
	}
	return rows
}

func (m *upsertMatrix) upsert(table, name string, ids ...int64) {
	m.want[table] = written(iospec.WriteModeUpsert, m.want[table], m.versions(table, name, ids...))
}

// upload has the component read the new input row and write the rows ids.
func (m *upsertMatrix) upload(srv *datagateway.ServerV2, input int64, name string, ids ...int64) {
	m.t.Helper()
	m.read(srv, "events", m.from, false, input)
	for _, table := range []string{"a", "b"} {
		uploadThroughServer(m.t, srv, table, partitionBatch(m.versions(table, name, ids...)))
	}
}

func (m *upsertMatrix) checkStep(step string) {
	m.t.Helper()
	m.check()
	if m.t.Failed() {
		m.t.Fatalf("%s failed", step)
	}
}

// load makes a whole load of run.
func (m *upsertMatrix) load(srv *datagateway.ServerV2, run uuid.UUID, input int64, name string, ids ...int64) {
	m.t.Helper()
	m.upload(srv, input, name, ids...)
	m.commit(srv)
	m.runs, m.from = append(m.runs, run), m.snapshot("events")
	for _, table := range []string{"a", "b"} {
		m.upsert(table, name, ids...)
	}
}

// foreignCommit has others commit once to each table: rows with a key of the
// stopped run and with a new one, or a compaction.
func (m *upsertMatrix) foreignCommit(kind string, ids ...int64) {
	m.t.Helper()
	switch kind {
	case "append":
		m.foreignAppend(ids...) // counts itself
		return
	case "compaction":
		cat, err := m.r.Catalog(context.Background())
		m.must(err)
		for _, table := range []string{"a", "b"} {
			res, err := icebergjob.CompactTable(context.Background(), cat, catalog.ToIdentifier(m.ns, table), icebergjob.CompactOpts{MinInputFiles: 2}, nil, uuid.NewString())
			if err != nil || res.Status != icebergjob.CompactCompacted {
				m.t.Fatalf("compact %s = %+v, %v", table, res, err)
			}
		}
	case "upsert":
		m.otherRun = m.other.newRun(m.otherRun)
		srv, err := m.other.gateway(m.otherRun, stopPoint{}, withStrategy(m.outputs, otherStrategy(m.strategy))...)
		m.must(err)
		for _, table := range []string{"a", "b"} {
			uploadThroughServer(m.t, srv, table, partitionBatch(m.versions(table, "foreign", ids...)))
			m.upsert(table, "foreign", ids...)
		}
		m.commit(srv)
	}
	m.foreign++
}

// TestIntegrationUpsertRecovery: the gateway dies around the commit of an upsert,
// others commit to its tables, and a retry of the pod or the next run carries the
// upsert out. Where it had not landed, it replaces what the others wrote with its
// keys; where it had, they came later and it is not made again.
func TestIntegrationUpsertRecovery(t *testing.T) {
	duck := newDuckDB(t)
	stops := []stopPoint{stopPrepareResponse, stopBeforeTable(2), stopCompleteRequest}
	for s, strategy := range []string{iospec.StrategyEqualityDelete, iospec.StrategyCopyOnWrite} {
		for landed, stop := range stops { // the number of tables that have the commit
			t.Run(fmt.Sprintf("%s/%s", strategy, stop), func(t *testing.T) {
				m := newUpsertMatrix(t, strategy, duck)
				input := int64(1)
				m.add("events", input)
				last := m.newRun()
				m.load(m.boot(last, stopPoint{}), last, input, "seed", 2, 3, 4, 5, 102, 103, 104, 105) // of two days
				m.checkStep("seed")

				for i, other := range []string{"append", "compaction", "upsert"} {
					retry := (s+landed+i)%2 == 0 // over the strategies, each case has both
					step := fmt.Sprintf("%s, %s", other, recoveryName(retry))
					fresh := int64(110 + 10*i)
					ids := []int64{2, 4, fresh}
					input++
					m.add("events", input)
					run := m.newRun(last)
					srv := m.boot(run, stop)
					m.upload(srv, input, step, ids...)
					if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err == nil && resp.Success {
						t.Fatalf("%s: Commit = %+v", step, resp)
					}
					m.stopped(run, m.names()...)
					to := m.snapshot("events")

					for n, table := range []string{"a", "b"} {
						if n < landed {
							m.upsert(table, step, ids...)
						}
					}
					m.foreignCommit(other, 2, fresh+2)
					next, srv := m.recover(run, retry)
					for n, table := range []string{"a", "b"} {
						if n >= landed {
							m.upsert(table, step, ids...)
						}
					}
					m.runs, m.from = append(m.runs, run), to
					m.checkStep(step)

					if last = next; !retry {
						input++
						m.add("events", input)
						m.load(srv, next, input, step+", goes on", 2, 5, fresh)
						m.checkStep(step + ", goes on")
					}
				}

				m.readers.check("all recovered")

				// Without the file with its keys the upsert cannot be made.
				if stop != stopBeforeTable(2) {
					return
				}
				input++
				m.add("events", input)
				run := m.newRun(last)
				srv := m.boot(run, stop)
				m.upload(srv, input, "blocked", 2, 200)
				if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err == nil && resp.Success {
					t.Fatalf("Commit = %+v", resp)
				}
				m.stopped(run, m.names()...)
				m.upsert("a", "blocked", 2, 200)
				files := m.unresolved().Intent.Tables[1].Files
				keys := slices.IndexFunc(files, func(f commitproto.File) bool { return f.Content != commitproto.ContentData })
				fs, err := loadLK(t, m.r, m.ns, "b").FS(context.Background())
				m.must(err)
				m.must(fs.Remove(files[keys].Path))
				gone := func(run uuid.UUID) {
					t.Helper()
					if _, err := m.gateway(run, stopPoint{}, m.outputs...); err == nil || !strings.Contains(err.Error(), "is gone") {
						t.Errorf("a gateway without the keys got %v", err)
					}
				}
				gone(run)
				gone(m.newRun(run))
				if in := m.unresolved(); in == nil || !in.Blocked || in.RunID != run {
					t.Errorf("intent %+v, want that of run %s blocked", in, run)
				}
				m.checkpoints(map[string]int64{"events": m.from})
				var records int
				m.must(m.db.QueryRow(context.Background(), "SELECT count(*) FROM component_commits WHERE run_id = $1", run).Scan(&records))
				if records != 0 {
					t.Errorf("%d records of the blocked commit", records)
				}
				m.readers.check("blocked")
			})
		}
	}
}

// maintenance starts the gateway of an iceberg-maintenance stage of another
// pipeline, which has the flow's tables as outputs.
func (f *upsertFlow) maintenance() *datagateway.ServerV2 {
	f.t.Helper()
	other := f.anotherPipeline("maintenance")
	run := other.newRun()
	token, err := tokens.MintRunToken(auth.WithCtxUser(context.Background(), &store.User{ID: uuid.New()}), f.signer,
		tokens.RunSpec{RunID: run.String(), ProjectID: f.fx.projectID, Warehouse: f.fx.warehouseName, Lifetime: time.Hour})
	f.must(err)
	tokenPath := filepath.Join(f.t.TempDir(), "token")
	f.must(os.WriteFile(tokenPath, []byte(token), 0o600))
	f.t.Setenv("RUN_ID", run.String())
	var outputs []iospec.Output
	for _, tbl := range f.tables {
		outputs = append(outputs, iospec.Output{Table: f.ns + "." + tbl, Write: &iospec.Write{Mode: iospec.WriteModeAppend}})
	}
	srv, err := datagateway.NewServerV2(&datagateway.Config{RunID: run.String(), PipelineName: "maintenance", ComponentName: harnessComponent,
		Outputs: outputs, TableMaintenance: true, LakekeeperURL: f.fx.catalogURL(), PipelineAPIJWKSURL: f.api.String() + jwksPath,
		RunTokenPath: tokenPath, HTTPAddr: fmt.Sprintf("127.0.0.1:%d", freePort(f.t))}, Factory)
	f.must(err)
	f.t.Cleanup(func() { srv.Close() })
	return srv
}

// objects returns the paths of the files in the data directory of a table.
func (f *upsertFlow) objects(tbl string) (paths []string) {
	f.t.Helper()
	bucket := "s3://" + storeBucket + "/"
	prefix := strings.TrimPrefix(strings.TrimRight(f.table(tbl).Location(), "/")+"/data/", bucket)
	for o := range f.fx.storeCore(f.t).Client.ListObjects(context.Background(), storeBucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		f.must(o.Err)
		paths = append(paths, bucket+o.Key)
	}
	slices.Sort(paths)
	return paths
}

// onlyLive checks that the data directory has the live files and no other.
func (f *upsertFlow) onlyLive(step string) {
	f.t.Helper()
	for _, tbl := range f.tables {
		data, deletes, _ := liveFiles(f.t, f.table(tbl))
		live := slices.Sorted(slices.Values(slices.Concat(data, deletes)))
		if got := f.objects(tbl); !slices.Equal(got, live) {
			f.t.Errorf("%s: %s has the files\n%s\nwant the live ones\n%s", step, tbl, strings.Join(got, "\n"), strings.Join(live, "\n"))
		}
	}
}

// TestIntegrationUpsertMaintenance: expiry and orphan cleanup leave an upsert that
// is not carried out alone, then remove the files nothing needs: the key files
// and unused rewrites of copy_on_write, and deletes once a compaction applied
// them. They never remove live delete files. It does not depend on the format
// version.
func TestIntegrationUpsertMaintenance(t *testing.T) {
	duck := newDuckDB(t)
	for _, strategy := range []string{iospec.StrategyEqualityDelete, iospec.StrategyCopyOnWrite} {
		t.Run(strategy, func(t *testing.T) {
			ctx := context.Background()
			f := newUpsertFlow(t, "3", strategy)
			f.duck = duck
			equality := strategy == iospec.StrategyEqualityDelete
			f.load("one", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
			f.load("two", 1, 2, 13)

			run := f.next()
			srv := f.boot(run, stopPrepareResponse)
			f.upload(srv, "three", 1, 3, 14)
			if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err == nil && resp.Success {
				t.Fatalf("Commit = %+v", resp)
			}
			f.stopped(run, f.ns+".flat", f.ns+".parts")
			keys := map[string][]string{} // key or delete files of the intent, by table
			for _, in := range f.unresolved().Intent.Tables {
				for _, file := range in.Files {
					if file.Content != commitproto.ContentData {
						keys[in.Table] = append(keys[in.Table], file.Path)
					}
				}
			}
			maintainer := f.maintenance()
			maintain := func(step string, skipped bool) {
				t.Helper()
				for _, tbl := range f.tables {
					expired, err := maintainer.ExpireSnapshots(ctx, &pb.ExpireSnapshotsRequest{Bucket: f.ns, Table: tbl})
					f.must(err)
					orphans, err := maintainer.DeleteOrphanFiles(ctx, &pb.DeleteOrphanFilesRequest{Bucket: f.ns, Table: tbl})
					f.must(err)
					for _, status := range []string{expired.Status, orphans.Status} {
						if strings.HasPrefix(status, "SKIPPED: unresolved commit intent") != skipped {
							t.Errorf("%s: maintenance of %s: %s, want it skipped: %v", step, tbl, status, skipped)
						}
					}
				}
			}
			maintain("prepared", true)
			if _, err := f.gateway(run, stopPoint{}, f.outputs...); !datagateway.IsAlreadyCommitted(err) {
				t.Fatalf("the retry got %v", err)
			}
			f.loaded("three", 1, 3, 14)
			f.scan("recovered")
			maintain("recovered", false)

			// A compaction overtakes an upsert, which then plans anew.
			srv = f.boot(f.next(), stopPoint{})
			f.upload(srv, "four", 2, 4, 15)
			release := f.gate.keep(2)
			wait := commitAsync(t, srv)
			f.gate.wait(t, 2)
			f.compact("overtaking compaction")
			release()
			wait()
			f.loaded("four", 2, 4, 15)
			f.scan("overtaken")

			expire := func(step string) {
				t.Helper()
				for _, tbl := range f.tables {
					res, err := icebergjob.ExpireTableSnapshots(ctx, f.cat, catalog.ToIdentifier(f.ns, tbl), icebergjob.ExpireOpts{OlderThan: 168 * time.Hour, RetainLast: 1, Now: later})
					if err != nil || res.Status != icebergjob.ExpireExpired || res.FilesLeft != 0 {
						t.Fatalf("%s: expire %s = %+v, %v", step, tbl, res, err)
					}
				}
				f.check(step)
			}
			expire("expiry")
			for _, tbl := range f.tables {
				data, deletes, _ := liveFiles(t, f.table(tbl))
				if equality != (len(deletes) > 0) {
					t.Errorf("%s has the delete files %v", tbl, deletes)
				}
				objects := f.objects(tbl)
				for _, path := range keys[tbl] {
					// Deletes went with their snapshot. Key files were in none.
					if slices.Contains(objects, path) == equality {
						t.Errorf("after the expiry, %s is there: %v", path, !equality)
					}
				}
				unused := slices.DeleteFunc(slices.Clone(objects), func(p string) bool {
					return !strings.Contains(p, survivorPrefix) || slices.Contains(data, p)
				})
				if equality != (len(unused) == 0) {
					t.Errorf("%s has the unused rewrites %v", tbl, unused)
				}
				res, err := icebergjob.DeleteTableOrphanFiles(ctx, f.cat, catalog.ToIdentifier(f.ns, tbl), icebergjob.OrphanOpts{OlderThan: time.Nanosecond, MaxFiles: 1000})
				if err != nil || !equality && res.Status != icebergjob.OrphanDeleted {
					t.Fatalf("orphans of %s = %+v, %v", tbl, res, err)
				}
			}
			f.onlyLive("orphan cleanup")
			f.check("orphan cleanup")

			f.compact("compaction")
			expire("expiry after the compaction")
			f.onlyLive("expiry after the compaction")
		})
	}
}
