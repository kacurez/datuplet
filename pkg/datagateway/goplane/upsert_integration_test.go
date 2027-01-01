//go:build integration

package goplane

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// upsertHarness is a component that upserts the same rows to two tables: flat,
// clustered, and parts, partitioned by day.
type upsertHarness struct {
	*commitHarness
	r       *lakekeeper.Resolver
	p       *Plane
	gate    *commitGate
	ns      string
	outputs []iospec.Output
	want    map[int64]partitionEvent // by id, which decides the day
}

var upsertTables = []string{"flat", "parts"}

func newUpsertHarness(t *testing.T, version string) *upsertHarness {
	u := &upsertHarness{commitHarness: newCommitHarness(t), ns: "up-" + uuid.NewString()[:8], want: map[int64]partitionEvent{}}
	u.r = resolver(t, u.fx)
	u.p = New(Config{Tables: ResolverTables{Resolver: u.r}})
	t.Cleanup(func() { u.p.Close() })
	u.gate = newCommitGate(t, u.fx)
	through := *u.fx // of the gateways; u.r is not through the gate
	through.lkPort = u.gate.port
	u.fx = &through
	day := []iospec.PartitionField{{Column: "ts", Transform: "day"}}
	u.outputs = []iospec.Output{
		{Table: u.ns + ".flat", ClusterBy: []string{"name"}, Write: &iospec.Write{Mode: "upsert", Key: []string{"id"}}},
		{Table: u.ns + ".parts", PartitionBy: day, Write: &iospec.Write{Mode: "upsert", Key: []string{"id", "ts"}}},
	}
	if version == "3" { // what the gateway creates
		return u
	}
	ctx := context.Background()
	cat, err := u.r.Catalog(ctx)
	u.must(err)
	u.must(cat.CreateNamespace(ctx, table.Identifier{u.ns}, nil))
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz})
	for i, tbl := range upsertTables {
		layout := lakekeeper.Layout{ClusterBy: u.outputs[i].ClusterBy}
		if tbl == "parts" {
			layout.PartitionBy = []lakekeeper.PartitionField{{SourceColumn: "ts", Transform: "day"}}
		}
		spec, err := lakekeeper.BuildPartitionSpec(layout.PartitionBy, sc)
		u.must(err)
		order, err := lakekeeper.BuildSortOrder(layout.ClusterBy, sc)
		u.must(err)
		_, err = cat.CreateTable(ctx, table.Identifier{u.ns, tbl}, sc, catalog.WithPartitionSpec(&spec), catalog.WithSortOrder(order),
			catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: version}))
		u.must(err)
	}
	return u
}

// row is the version name of the row id.
func upsertRow(id int64, name string) partitionEvent {
	return partitionEvent{id: id, name: name, day: int(id % 3)}
}

// write has two writers of each table write the version name of the rows ids.
func (u *upsertHarness) write(srv *datagateway.ServerV2, name string, ids ...int64) {
	u.t.Helper()
	for _, tbl := range upsertTables {
		for _, part := range [][]int64{ids[:len(ids)/2], ids[len(ids)/2:]} {
			var rows []partitionEvent
			for _, id := range part {
				rows = append(rows, upsertRow(id, name))
			}
			if len(rows) > 0 {
				uploadThroughServer(u.t, srv, tbl, partitionBatch(rows))
			}
		}
	}
}

func (u *upsertHarness) wrote(name string, ids ...int64) {
	for _, id := range ids {
		u.want[id] = upsertRow(id, name)
	}
}

func (u *upsertHarness) boot(run uuid.UUID, stop stopPoint) *datagateway.ServerV2 {
	u.t.Helper()
	srv, err := u.gateway(run, stop, u.outputs...)
	u.must(err)
	return srv
}

func (u *upsertHarness) commit(srv *datagateway.ServerV2) {
	u.t.Helper()
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err != nil || !resp.Success {
		u.t.Fatalf("Commit = %+v, %v", resp, err)
	}
}

// check compares both tables, as iceberg-go's scan and the gateway's reader
// return them, with the latest version of every row, and the last snapshot.
func (u *upsertHarness) check(step, operation string) {
	u.t.Helper()
	var events []partitionEvent
	for _, r := range u.want {
		events = append(events, r)
	}
	want := eventRows(u.t, events)
	for _, tbl := range upsertTables {
		tb := loadLK(u.t, u.r, u.ns, tbl)
		if got := multiset(u.t, tb); !slices.Equal(got, want) {
			u.t.Errorf("%s: %s holds\n%s\nwant\n%s", step, tbl, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		tr, err := u.p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: u.ns, Table: tbl, RawParquet: true})
		u.must(err)
		if got := partRows(readParts(u.t, tr)...); !slices.Equal(got, want) {
			u.t.Errorf("%s: the gateway reads from %s\n%s\nwant\n%s", step, tbl, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		tr.Close()
		if got := string(tb.CurrentSnapshot().Summary.Operation); got != operation {
			u.t.Errorf("%s: %s: operation %s, want %s", step, tbl, got, operation)
		}
	}
	if in := u.unresolved(); in != nil {
		u.t.Errorf("%s: unresolved %+v", step, in)
	}
}

func multiset(t *testing.T, tb *table.Table) []string {
	t.Helper()
	at, err := tb.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer at.Release()
	tr := array.NewTableReader(at, 0)
	defer tr.Release()
	var recs []arrow.RecordBatch
	for tr.Next() {
		rec := tr.RecordBatch()
		rec.Retain()
		recs = append(recs, rec)
	}
	return partRows(summarize(t, "scan", recs))
}

// checkFiles checks the field ids in the footers of all live files, and that the
// table has delete files.
func (u *upsertHarness) checkFiles(tbl string, equality []int, columns ...string) {
	u.t.Helper()
	ctx := context.Background()
	tb := loadLK(u.t, u.r, u.ns, tbl)
	fs, err := tb.FS(ctx)
	u.must(err)
	deletes := 0
	for m, err := range tb.AllManifests(ctx) {
		u.must(err)
		for e, err := range m.Entries(fs, true) {
			u.must(err)
			df := e.DataFile()
			want := []string{"id=1", "name=2", "ts=3"}
			if df.ContentType() == iceberg.EntryContentEqDeletes {
				deletes++
				want = columns
				if !slices.Equal(df.EqualityFieldIDs(), equality) {
					u.t.Errorf("%s has the equality ids %v", df.FilePath(), df.EqualityFieldIDs())
				}
			}
			f, err := fs.Open(df.FilePath())
			u.must(err)
			r, err := file.NewParquetReader(f)
			u.must(err)
			var got []string
			root := r.MetaData().Schema.Root()
			for i := range root.NumFields() {
				got = append(got, fmt.Sprintf("%s=%d", root.Field(i).Name(), root.Field(i).FieldID()))
			}
			r.Close()
			if !slices.Equal(got, want) {
				u.t.Errorf("%s has the columns %v, want %v", df.FilePath(), got, want)
			}
		}
	}
	if deletes == 0 {
		u.t.Errorf("%s has no equality deletes", tbl)
	}
}

func TestIntegrationUpsert(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			ctx := context.Background()
			u := newUpsertHarness(t, version)
			last := u.newRun()
			next := func() uuid.UUID { last = u.newRun(last); return last }

			srv := u.boot(last, stopPoint{})
			u.write(srv, "one", 1, 2, 3, 4, 5, 6)
			u.commit(srv)
			u.wrote("one", 1, 2, 3, 4, 5, 6)
			u.check("into empty tables", "append")
			if got := loadLK(t, u.r, u.ns, "flat").Metadata().Version(); fmt.Sprint(got) != version {
				t.Fatalf("format version %d", got)
			}

			srv = u.boot(next(), stopPoint{})
			u.write(srv, "two", 2, 3, 7, 8)
			u.commit(srv)
			u.wrote("two", 2, 3, 7, 8)
			u.check("over rows", "overwrite")
			u.checkFiles("flat", []int{1}, "id=1")
			u.checkFiles("parts", []int{1, 3}, "id=1", "ts=3")

			// No rows change nothing.
			before := loadLK(t, u.r, u.ns, "flat").CurrentSnapshot().SnapshotID
			srv = u.boot(next(), stopPoint{})
			for _, tbl := range upsertTables {
				openCloseEmpty(t, srv, tbl)
			}
			u.commit(srv)
			if got := loadLK(t, u.r, u.ns, "flat").CurrentSnapshot().SnapshotID; got != before {
				t.Error("an upsert without rows made a snapshot")
			}

			// Another writer appends after the commits were planned, so both get
			// a 409. The deletes are of the later snapshot: they also apply to
			// what it appended.
			srv = u.boot(next(), stopPoint{})
			u.write(srv, "three", 3, 9)
			release := u.gate.keep(2)
			defer release()
			done := make(chan string, 1)
			go func() {
				resp, err := srv.Commit(ctx, &pb.CommitRequest{})
				done <- fmt.Sprintf("%+v, %v", resp, err)
			}()
			u.gate.wait(t, 2)
			u.foreignAppend("foreign", 9, 10)
			release()
			if got := <-done; !strings.Contains(got, "success:true") {
				t.Fatalf("Commit = %s", got)
			}
			u.wrote("foreign", 10)
			u.wrote("three", 3, 9)
			u.check("after a concurrent append", "overwrite")

			// Dead gateways: the row delta is made from the stored intent.
			id := int64(20)
			for _, stop := range []stopPoint{stopPrepareResponse, stopBeforeTable(2), stopAfterTable(2), stopCompleteRequest} {
				for _, retry := range []bool{true, false} {
					name := fmt.Sprintf("%s retry=%v", stop, retry)
					run := next()
					srv := u.boot(run, stop)
					u.write(srv, name, 1, 3, id, id+1)
					if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err == nil && resp.Success {
						t.Fatalf("%s: Commit = %+v", name, resp)
					}
					u.stopped(run, u.ns+".flat", u.ns+".parts")
					if retry {
						if _, err := u.gateway(run, stopPoint{}, u.outputs...); !datagateway.IsAlreadyCommitted(err) {
							t.Fatalf("%s: the retry got %v", name, err)
						}
					} else {
						u.boot(next(), stopPoint{})
					}
					u.wrote(name, 1, 3, id, id+1)
					u.check(name, "overwrite")
					for _, tbl := range upsertTables {
						if n := snapshotsWith(loadLK(t, u.r, u.ns, tbl), "datuplet.run-id", run.String()); n != 1 {
							t.Errorf("%s: %s has %d snapshots of the run", name, tbl, n)
						}
					}
					id += 2
				}
			}
		})
	}
}

// foreignAppend has a writer that is not part of the protocol append rows.
func (u *upsertHarness) foreignAppend(name string, ids ...int64) {
	u.t.Helper()
	ctx := context.Background()
	cat, err := u.r.Catalog(ctx)
	u.must(err)
	for _, tbl := range upsertTables {
		target, err := u.r.LoadOrCreateForWrite(ctx, u.ns, tbl, nil, lakekeeper.Layout{})
		u.must(err)
		var rows []partitionEvent
		for _, id := range ids {
			rows = append(rows, upsertRow(id, name))
		}
		rec := partitionBatch(rows)
		key := "foreign-" + uuid.NewString()
		w, err := u.p.OpenTableWriter(ctx, datagateway.WriterSpec{DataPrefix: target.BasePath, FilePrefix: key, Schema: eventSchema,
			Creds: target.VendedCreds, Table: u.ns + "." + tbl, PartitionSpec: &target.Spec, TableSchema: target.Schema})
		u.must(err)
		u.must(w.Write(ctx, rec))
		rec.Release()
		files, err := w.Close(ctx)
		u.must(err)
		var part *icebergjob.PartitionedFiles
		if !target.Spec.IsUnpartitioned() {
			part = &icebergjob.PartitionedFiles{SpecID: files[0].SpecID}
			for _, f := range files {
				part.Tuples = append(part.Tuples, f.Partition)
			}
		}
		_, err = icebergjob.CommitTableFiles(ctx, cat, catalog.ToIdentifier(u.ns, tbl), paths(files), part, icebergjob.WriteModeAppend, nil, key)
		u.must(err)
	}
}

// TestIntegrationUpsertMissingDeletes: a recovery that does not find a delete
// file blocks instead of adding the rows alone.
func TestIntegrationUpsertMissingDeletes(t *testing.T) {
	ctx := context.Background()
	u := newUpsertHarness(t, "3")
	first := u.newRun()
	srv := u.boot(first, stopPoint{})
	u.write(srv, "one", 1, 2)
	u.commit(srv)
	u.wrote("one", 1, 2)

	run := u.newRun(first)
	srv = u.boot(run, stopPrepareResponse)
	u.write(srv, "two", 1, 2)
	if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err == nil {
		t.Fatalf("Commit = %+v", resp)
	}
	fs, err := loadLK(t, u.r, u.ns, "flat").FS(ctx)
	u.must(err)
	files := u.unresolved().Intent.Tables[0].Files
	i := slices.IndexFunc(files, func(f commitproto.File) bool { return f.Content == commitproto.ContentEqualityDelete })
	u.must(fs.Remove(files[i].Path))
	if _, err := u.gateway(run, stopPoint{}, u.outputs...); err == nil || datagateway.IsAlreadyCommitted(err) {
		t.Errorf("the retry got %v", err)
	}
	if in := u.unresolved(); in == nil || !in.Blocked {
		t.Errorf("intent %+v, want it blocked", in)
	}
	if got, want := multiset(t, loadLK(t, u.r, u.ns, "flat")), eventRows(t, []partitionEvent{u.want[1], u.want[2]}); !slices.Equal(got, want) {
		t.Errorf("rows %v, want %v", got, want)
	}
}

// TestIntegrationUpsertOlderSpec: rows of an older partition spec that become
// live after prepare block the recovery, which could never replace them.
func TestIntegrationUpsertOlderSpec(t *testing.T) {
	ctx := context.Background()
	u := newUpsertHarness(t, "3")
	ident := catalog.ToIdentifier(u.ns, "parts")
	cat, err := u.r.Catalog(ctx)
	u.must(err)
	u.must(cat.CreateNamespace(ctx, table.Identifier{u.ns}, nil))
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz})
	_, err = cat.CreateTable(ctx, ident, sc, catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: "3"}))
	u.must(err)
	parts := u.outputs[1]
	load := func(run uuid.UUID, out iospec.Output, stop stopPoint, ids ...int64) error {
		t.Helper()
		srv, err := u.gateway(run, stop, out)
		u.must(err)
		var rows []partitionEvent
		for _, id := range ids {
			rows = append(rows, upsertRow(id, "a"))
		}
		uploadThroughServer(t, srv, "parts", partitionBatch(rows))
		resp, err := srv.Commit(ctx, &pb.CommitRequest{})
		if err == nil && !resp.Success {
			err = errors.New(resp.Error)
		}
		return err
	}
	first := u.newRun()
	u.must(load(first, iospec.Output{Table: parts.Table, Write: &iospec.Write{Mode: "append"}}, stopPoint{}, 1, 2))
	old := loadLK(t, u.r, u.ns, "parts").CurrentSnapshot().SnapshotID
	second := u.newRun(first)
	u.must(load(second, iospec.Output{Table: parts.Table, PartitionBy: parts.PartitionBy, Write: &iospec.Write{Mode: "replace"}}, stopPoint{}, 1, 2))

	run := u.newRun(second)
	if err := load(run, parts, stopPrepareResponse, 1, 3); err == nil {
		t.Fatal("the gateway did not stop after prepare")
	}
	txn := loadLK(t, u.r, u.ns, "parts").NewTransaction()
	u.must(txn.RollbackToSnapshot(old))
	_, err = txn.Commit(ctx)
	u.must(err)

	if _, err := u.gateway(run, stopPoint{}, parts); err == nil || datagateway.IsAlreadyCommitted(err) || !strings.Contains(err.Error(), "older partition spec") {
		t.Errorf("the retry got %v", err)
	}
	if in := u.unresolved(); in == nil || !in.Blocked {
		t.Errorf("intent %+v, want it blocked", in)
	}
	if got := loadLK(t, u.r, u.ns, "parts").CurrentSnapshot().SnapshotID; got != old {
		t.Error("the recovery changed the table")
	}
}

func TestIntegrationUpsertRefusals(t *testing.T) {
	ctx := context.Background()
	fx := sharedFixture(t)
	ns := "upr-" + uuid.NewString()[:8]
	maxKeys := int64(3)
	server := func(out iospec.Output) *datagateway.ServerV2 {
		out.Table = ns + ".t"
		return startConfiguredServer(t, fx, datagateway.Config{RunID: uuid.NewString(), Outputs: []iospec.Output{out}, UpsertMaxKeys: maxKeys, MaxPendingDeleteKeys: 4})
	}
	upsert := iospec.Output{Write: &iospec.Write{Mode: "upsert", Key: []string{"id"}}}
	// load returns why the rows were refused, "" if they were committed.
	load := func(ids ...int64) string {
		t.Helper()
		srv := server(upsert)
		open, err := srv.OpenWriter(ctx, &pb.OpenWriterRequest{Table: "t", InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
		if err != nil {
			return err.Error()
		}
		var rows []partitionEvent
		for _, id := range ids {
			rows = append(rows, partitionEvent{id, "a", 0})
		}
		resp, err := http.Post(open.HttpEndpoint, "application/vnd.apache.arrow.stream", bytes.NewReader(serverIPCBytes(t, partitionBatch(rows))))
		if err != nil {
			t.Fatal(err)
		}
		msg, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Sprintf("HTTP %d: %s", resp.StatusCode, msg)
		}
		if _, err := srv.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: open.WriterId}); err != nil {
			return err.Error()
		}
		if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err != nil {
			return err.Error()
		} else if !resp.Success {
			t.Fatalf("Commit = %+v", resp)
		}
		return ""
	}
	bad := upsert
	bad.Write = &iospec.Write{Mode: "upsert", Key: []string{"nope"}}
	srv := server(bad)
	open, err := srv.OpenWriter(ctx, &pb.OpenWriterRequest{Table: "t", InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(open.HttpEndpoint, "application/vnd.apache.arrow.stream", bytes.NewReader(serverIPCBytes(t, partitionBatch([]partitionEvent{{1, "a", 0}}))))
	if err != nil {
		t.Fatal(err)
	}
	msg, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(msg), "which is in write.key") {
		t.Errorf("a key that is not a column: HTTP %d: %s", resp.StatusCode, msg)
	}
	cat, err := resolver(t, fx).Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := cat.CheckTableExists(ctx, catalog.ToIdentifier(ns, "t")); err != nil && !strings.Contains(err.Error(), "NoSuch") || ok {
		t.Errorf("the table exists: %v, %v", ok, err)
	}

	// The table has no rows, but it could when the commit is made.
	maxKeys = 5
	if got := load(1, 2, 3, 4, 5); !strings.Contains(got, "this run would add 5 keys, more than the 4 that can be pending") {
		t.Errorf("more keys than can be pending into an empty table: %q", got)
	}
	maxKeys = 3
	for _, step := range []struct {
		ids  []int64
		want string
	}{
		{[]int64{1, 1}, "the key (id=1) was written twice"},
		{[]int64{1, 2, 3, 4}, "gateway.upsertMaxKeys"},
		{[]int64{1, 2, 3}, ""}, // adds no deletes
		{[]int64{1, 2, 3}, ""}, // 3 of 4
		{[]int64{1, 2}, "has at least 3 pending equality deletes, and this run would add 2: the limit is 4"},
		{[]int64{4}, ""},
		{[]int64{5}, "has at least 4 pending equality deletes"},
	} {
		if got := load(step.ids...); step.want == "" && got != "" || !strings.Contains(got, step.want) {
			t.Fatalf("%v: %q, want %q", step.ids, got, step.want)
		}
	}
	if _, ids := lkScan(t, loadLK(t, resolver(t, fx), ns, "t"), nil); !slices.Equal(ids, []int64{1, 2, 3, 4}) {
		t.Errorf("ids %v", ids)
	}
	if res, err := icebergjob.CompactTable(ctx, cat, catalog.ToIdentifier(ns, "t"), icebergjob.CompactOpts{}, nil, "compact"); err != nil || res.Status != icebergjob.CompactCompacted {
		t.Fatalf("CompactTable = %+v, %v", res, err)
	}
	if got := load(5); got != "" {
		t.Errorf("after the compaction: %q", got)
	}
	if _, ids := lkScan(t, loadLK(t, resolver(t, fx), ns, "t"), nil); !slices.Equal(ids, []int64{1, 2, 3, 4, 5}) {
		t.Errorf("ids after the compaction %v", ids)
	}
	// The limit is not for copy_on_write, which leaves no deletes.
	if got := load(1, 2, 3); got != "" {
		t.Fatalf("up to the limit: %q", got)
	}
	if got := load(6); !strings.Contains(got, "or use write.strategy copy_on_write") {
		t.Errorf("above the limit: %q", got)
	}
	upsert.Write = &iospec.Write{Mode: "upsert", Key: []string{"id"}, Strategy: iospec.StrategyCopyOnWrite}
	if got := load(6, 4); got != "" {
		t.Errorf("by copy_on_write: %q", got)
	}
	if _, ids := lkScan(t, loadLK(t, resolver(t, fx), ns, "t"), nil); !slices.Equal(ids, []int64{1, 2, 3, 4, 5, 6}) {
		t.Errorf("ids after copy_on_write %v", ids)
	}
}
