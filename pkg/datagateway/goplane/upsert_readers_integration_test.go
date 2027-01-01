//go:build integration

package goplane

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// duckDBBinEnv names a datuplet-query binary, which is not in this module. With
// it, tables are also read with DuckDB, and a DuckDB that does not work fails
// the test. PR CI sets it. Locally:
//
//	go build -C components/queryengine -tags duckdb_arrow -o /tmp/datuplet-query ./cmd/datuplet-query
//	GOPLANE_DATUPLET_QUERY=/tmp/datuplet-query go test -tags=integration -run Upsert ./pkg/datagateway/goplane/
const duckDBBinEnv = "GOPLANE_DATUPLET_QUERY"

// duckDB reads the fixture's tables with DuckDB the way a user of
// datuplet-query does.
type duckDB struct{ bin, home string }

// newDuckDB returns nil, and shows a skipped subtest, without the binary.
func newDuckDB(t *testing.T) *duckDB {
	t.Helper()
	bin := os.Getenv(duckDBBinEnv)
	if bin == "" {
		t.Run("duckdb", func(t *testing.T) { t.Skipf("%s is not set: not compared with DuckDB", duckDBBinEnv) })
		return nil
	}
	fx := sharedFixture(t)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"token":%q}`, dummyCatalogJWT)
	}))
	t.Cleanup(api.Close)
	d := &duckDB{bin: bin, home: t.TempDir()}
	cluster, err := json.Marshal(map[string]any{
		"lakekeeper_url": fx.catalogURL(), "warehouse_name": fx.warehouseName, "pipeline_api_url": api.URL,
		"projects": []map[string]string{{"id": "p", "name": "p", "lakekeeper_project_id": fx.projectID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// DuckDB keeps its extensions in the home directory: share the real one's.
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{
		os.MkdirAll(filepath.Join(home, ".duckdb"), 0o755),
		os.Symlink(filepath.Join(home, ".duckdb"), filepath.Join(d.home, ".duckdb")),
		os.Mkdir(filepath.Join(d.home, ".datuplet"), 0o700),
		os.WriteFile(filepath.Join(d.home, ".datuplet", "cluster.json"), cluster, 0o600),
		os.WriteFile(filepath.Join(d.home, ".datuplet", "api-token"), []byte("x"), 0o600),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return d
}

// query returns the rows of the result.
func (d *duckDB) query(t *testing.T, sql string) [][]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, d.bin, "--format", "csv", "--max-rows", "10000", "--sql", sql)
	cmd.Env = append(os.Environ(), "HOME="+d.home)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil || stderr.Len() > 0 {
		t.Fatalf("datuplet-query: %v\n%s\n%s", err, stderr.String(), sql)
	}
	rows, err := csv.NewReader(&stdout).ReadAll()
	if err != nil || len(rows) == 0 {
		t.Fatalf("datuplet-query: %d rows, %v", len(rows), err)
	}
	return rows[1:]
}

// upsertFlow runs loads into flat, clustered, and parts, partitioned by day and
// clustered, and knows what each table must hold.
type upsertFlow struct {
	*upsertHarness
	cat    catalog.Catalog // not through the gate
	duck   *duckDB
	last   uuid.UUID
	tables []string // the ones in use
	rows   map[string][]partitionEvent
	kinds  map[string]int // parts the gateway served, by kind
}

func newUpsertFlow(t *testing.T, version, strategy string) *upsertFlow {
	t.Helper()
	ctx := context.Background()
	f := &upsertFlow{upsertHarness: newUpsertHarness(t, "3"), tables: upsertTables, // creates no table
		rows: map[string][]partitionEvent{}, kinds: map[string]int{}}
	f.outputs[1].ClusterBy = []string{"name"}
	f.use(strategy)
	f.last = f.newRun()
	cat, err := f.r.Catalog(ctx)
	f.must(err)
	f.cat = cat
	if version == "3" {
		return f
	}
	f.must(cat.CreateNamespace(ctx, table.Identifier{f.ns}, nil))
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz})
	order, err := lakekeeper.BuildSortOrder([]string{"name"}, sc)
	f.must(err)
	for tbl, fields := range map[string][]lakekeeper.PartitionField{"flat": nil, "parts": {{SourceColumn: "ts", Transform: "day"}}} {
		spec, err := lakekeeper.BuildPartitionSpec(fields, sc)
		f.must(err)
		_, err = cat.CreateTable(ctx, table.Identifier{f.ns, tbl}, sc, catalog.WithPartitionSpec(&spec), catalog.WithSortOrder(order),
			catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: version}))
		f.must(err)
	}
	return f
}

func versions(name string, ids ...int64) (rows []partitionEvent) {
	for _, id := range ids {
		rows = append(rows, upsertRow(id, name))
	}
	return rows
}

// written returns the rows of a table that has old once the write of added is
// committed. The key is the id, which decides the day.
func written(mode string, old, added []partitionEvent) []partitionEvent {
	var same func(a, b partitionEvent) bool
	switch mode {
	case iospec.WriteModeAppend:
		same = func(a, b partitionEvent) bool { return false }
	case iospec.WriteModeReplace:
		same = func(a, b partitionEvent) bool { return true }
	case iospec.WriteModeReplacePartitions:
		same = func(a, b partitionEvent) bool { return a.day == b.day }
	case iospec.WriteModeUpsert:
		same = func(a, b partitionEvent) bool { return a.id == b.id }
	default:
		panic(mode)
	}
	kept := slices.DeleteFunc(slices.Clone(old), func(o partitionEvent) bool {
		return slices.ContainsFunc(added, func(a partitionEvent) bool { return same(o, a) })
	})
	return append(kept, added...)
}

func (f *upsertFlow) next() uuid.UUID {
	f.last = f.newRun(f.last)
	return f.last
}

// load commits the version name of the rows ids to the tables in use.
func (f *upsertFlow) load(name string, ids ...int64) {
	f.t.Helper()
	srv := f.boot(f.next(), stopPoint{})
	f.upload(srv, name, ids...)
	f.commit(srv)
	f.loaded(name, ids...)
}

func (f *upsertFlow) upload(srv *datagateway.ServerV2, name string, ids ...int64) {
	f.t.Helper()
	for _, tbl := range f.tables {
		uploadThroughServer(f.t, srv, tbl, partitionBatch(versions(name, ids...)))
	}
}

func (f *upsertFlow) loaded(name string, ids ...int64) {
	for i, tbl := range upsertTables {
		if slices.Contains(f.tables, tbl) {
			f.rows[tbl] = written(f.outputs[i].Write.Mode, f.rows[tbl], versions(name, ids...))
		}
	}
}

func (f *upsertFlow) table(tbl string) *table.Table { return loadLK(f.t, f.r, f.ns, tbl) }

// compact compacts the tables in use, after which no delete file is left.
func (f *upsertFlow) compact(step string) {
	f.t.Helper()
	for _, tbl := range f.tables {
		res, err := icebergjob.CompactTable(context.Background(), f.cat, catalog.ToIdentifier(f.ns, tbl),
			icebergjob.CompactOpts{MinInputFiles: 2}, nil, uuid.NewString())
		if err != nil || res.Status != icebergjob.CompactCompacted {
			f.t.Fatalf("%s: compact %s = %+v, %v", step, tbl, res, err)
		}
	}
	f.noDeletes(step)
}

func (f *upsertFlow) noDeletes(step string) {
	f.t.Helper()
	for _, tbl := range f.tables {
		tb := f.table(tbl)
		_, deletes, pending := liveFiles(f.t, tb)
		if total := tb.CurrentSnapshot().Summary.Properties["total-equality-deletes"]; len(deletes) != 0 || pending != 0 || total != "" && total != "0" {
			f.t.Errorf("%s: %s has the delete files %v, %s pending deletes in the summary", step, tbl, deletes, total)
		}
	}
}

// check compares the rows each reader returns with what the tables must hold:
// iceberg-go, the gateway with and without raw files, and DuckDB; also of the
// name alone, which is not in the key. The gateway always returns all columns.
func (f *upsertFlow) check(step string) {
	f.t.Helper()
	ctx := context.Background()
	differ := func(reader, tbl string, got, want []string) {
		f.t.Helper()
		if !slices.Equal(got, want) {
			f.t.Errorf("%s: %s reads from %s\n%s\nwant\n%s", step, reader, tbl, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
	var selects []string
	want := map[string][]string{} // of DuckDB
	for _, tbl := range f.tables {
		all := eventRows(f.t, f.rows[tbl])
		var names []string
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
		for _, r := range f.rows[tbl] {
			names = append(names, r.name)
			want[tbl] = append(want[tbl], fmt.Sprintf("%d %s %d", r.id, r.name, base+int64(r.day)*dayMicros+r.id))
		}
		slices.Sort(names)
		slices.Sort(want[tbl])
		want[tbl+" names"], want[tbl+" count"] = names, []string{fmt.Sprint(len(names))}

		tb := f.table(tbl)
		differ("iceberg-go", tbl, multiset(f.t, tb), all)
		differ("iceberg-go, the names,", tbl, scanNames(f.t, tb), names)
		for _, raw := range []bool{true, false} {
			tr, err := f.p.OpenTableReader(ctx, datagateway.ReaderSpec{Namespace: f.ns, Table: tbl, RawParquet: raw})
			f.must(err)
			parts := readParts(f.t, tr)
			tr.Close()
			differ(fmt.Sprintf("the gateway (raw: %v)", raw), tbl, partRows(parts...), all)
			for _, p := range parts {
				if f.kinds[p.kind]++; p.kind == "raw" && !raw {
					f.t.Errorf("%s: %s: a raw part that was not asked for", step, tbl)
				}
			}
		}
		from := fmt.Sprintf(`FROM lk.%q.%q`, f.ns, tbl)
		selects = append(selects,
			fmt.Sprintf("SELECT '%s' AS what, id || ' ' || name || ' ' || epoch_us(ts) AS val %s", tbl, from),
			fmt.Sprintf("SELECT '%s names', name %s", tbl, from),
			fmt.Sprintf("SELECT '%s count', count(*)::VARCHAR %s", tbl, from))
	}
	if f.duck == nil {
		return
	}
	got := map[string][]string{}
	for _, row := range f.duck.query(f.t, strings.Join(selects, " UNION ALL ")) {
		got[row[0]] = append(got[row[0]], row[1])
	}
	for what, rows := range want {
		slices.Sort(got[what])
		differ("DuckDB", what, got[what], rows)
	}
}

// scan is check with iceberg-go alone.
func (f *upsertFlow) scan(step string) {
	f.t.Helper()
	for _, tbl := range f.tables {
		if got, want := multiset(f.t, f.table(tbl)), eventRows(f.t, f.rows[tbl]); !slices.Equal(got, want) {
			f.t.Errorf("%s: %s holds\n%s\nwant\n%s", step, tbl, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
}

func scanNames(t *testing.T, tb *table.Table) (names []string) {
	t.Helper()
	at, err := tb.Scan(table.WithSelectedFields("name")).ToArrowTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer at.Release()
	if at.NumCols() != 1 {
		t.Fatalf("a scan of the names has the schema %s", at.Schema())
	}
	for _, c := range at.Column(0).Data().Chunks() {
		for i := range c.Len() {
			names = append(names, c.ValueStr(i))
		}
	}
	slices.Sort(names)
	return names
}

func eachUpsert(t *testing.T, test func(t *testing.T, version, strategy string)) {
	for _, strategy := range []string{iospec.StrategyEqualityDelete, iospec.StrategyCopyOnWrite} {
		for _, version := range []string{"2", "3"} {
			t.Run(strategy+"/v"+version, func(t *testing.T) { test(t, version, strategy) })
		}
	}
}

func otherStrategy(strategy string) string {
	if strategy == iospec.StrategyCopyOnWrite {
		return iospec.StrategyEqualityDelete
	}
	return iospec.StrategyCopyOnWrite
}

// TestIntegrationUpsertReaders: an upserted table reads the same through
// iceberg-go, the gateway and DuckDB, before and after compaction.
func TestIntegrationUpsertReaders(t *testing.T) {
	duck := newDuckDB(t)
	eachUpsert(t, func(t *testing.T, version, strategy string) {
		f := newUpsertFlow(t, version, strategy)
		f.duck = duck
		deletes := strategy == iospec.StrategyEqualityDelete
		pending := func(step string, want bool) {
			t.Helper()
			for _, tbl := range f.tables {
				if _, _, n := liveFiles(t, f.table(tbl)); (n > 0) != want {
					t.Errorf("%s: %s has %d pending deletes, want some: %v", step, tbl, n, want)
				}
			}
		}

		f.load("one", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
		for _, tbl := range f.tables {
			if v := f.table(tbl).Metadata().Version(); fmt.Sprint(v) != version {
				t.Fatalf("%s has format version %d", tbl, v)
			}
		}
		f.check("insert")
		f.load("two", 2, 3, 4, 7, 13)
		f.check("overlapping upsert")
		pending("overlapping upsert", deletes)
		f.load("new", 20, 21) // no row has these keys
		f.scan("upsert that replaces nothing")
		f.load("two", 2, 3, 4) // the rows that are there
		f.scan("upsert of the same rows")
		f.use(otherStrategy(strategy))
		f.load("mixed", 1, 3, 13, 20, 22)
		f.use(strategy)
		f.load("mixed again", 1, 5, 22)
		f.check("mixed strategies")
		pending("mixed strategies", true)

		f.compact("compaction")
		f.check("compaction")
		f.load("three", 3, 6, 22, 23)
		f.check("upsert into compacted files")
		f.compact("second compaction")
		f.check("second compaction")
		if f.kinds["raw"] == 0 || f.kinds["decoded"] == 0 {
			t.Errorf("the gateway served %v, want both kinds", f.kinds)
		}
	})
}
