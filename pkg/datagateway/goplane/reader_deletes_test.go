package goplane

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// Random upserts, appends and position deletes: the gateway, iceberg-go's scan
// (pt.rows compares the two) and a model of the table have the same rows.
func TestReadDeletesMatchesScan(t *testing.T) {
	byName := []lakekeeper.PartitionField{{SourceColumn: "name", Transform: "identity"}}
	for _, version := range []string{"2", "3"} {
		for name, layout := range map[string]lakekeeper.Layout{"flat": {}, "partitioned": {PartitionBy: byName}} {
			t.Run("v"+version+"/"+name, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(7, uint64(len(name))))
				pt := newPartTable(t, eventSchema)
				pt.recreate(version, layout)
				txn := pt.tbl.NewTransaction()
				if err := txn.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeMergeOnRead}); err != nil {
					t.Fatal(err)
				}
				if _, err := txn.Commit(context.Background()); err != nil {
					t.Fatal(err)
				}
				var model []evRow
				// batch has up to n rows that differ in their id and name, or in
				// their id if oneName is set.
				batch := func(n int, oneName bool) (rows []evRow) {
					for range n {
						r := evRow{rng.Int64N(40), string(rune('a' + rng.IntN(3))), rng.Int64N(1 << 40)}
						if !slices.ContainsFunc(rows, func(o evRow) bool { return o.id == r.id && (oneName || o.name == r.name) }) {
							rows = append(rows, r)
						}
					}
					return rows
				}
				for step := range 12 {
					switch op := rng.IntN(5); {
					case step == 0 || op == 0:
						rows := batch(25, false)
						pt.commit(pt.write(pt.spec(), events(rows...)), icebergjob.WriteModeAppend)
						model = append(model, rows...)
					case step == 1: // position deletes; iceberg-go's Delete is unsafe after an upsert
						id := model[0].id
						if _, err := pt.reload().Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), id), nil); err != nil {
							t.Fatal(err)
						}
						model = slices.DeleteFunc(model, func(r evRow) bool { return r.id == id })
					default:
						key, one := []string{"id", "name"}, layout.PartitionBy == nil && op == 1
						if one {
							key = key[:1]
						}
						rows := batch(12, one)
						pt.upsert(key, events(rows...))
						model = slices.DeleteFunc(model, func(r evRow) bool {
							return slices.ContainsFunc(rows, func(n evRow) bool { return n.id == r.id && (one || n.name == r.name) })
						})
						model = append(model, rows...)
					}
					if got, want := pt.rows(), allRows([]arrow.RecordBatch{events(model...)}); !slices.Equal(got, want) {
						t.Fatalf("step %d: rows\n%v\nwant\n%v", step, got, want)
					}
				}
				tasks, err := pt.reload().Scan().PlanFiles(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				positions, equality := 0, 0
				for _, task := range tasks {
					positions += len(task.DeleteFiles) + len(task.DeletionVectorFiles)
					equality += len(task.EqualityDeleteFiles)
				}
				if positions == 0 || equality < 5 {
					t.Errorf("the last read had %d position and %d equality deletes to apply", positions, equality)
				}
			})
		}
	}
}

// foreignDelete commits an equality delete of the rows of keys, columns of the
// table, with the partition spec id 0, as another engine can.
func (pt *ptab) foreignDelete(keys arrow.RecordBatch) {
	pt.t.Helper()
	tbl := pt.reload()
	var ids []int
	for _, f := range keys.Schema().Fields() {
		c, _ := tbl.Schema().FindFieldByName(f.Name)
		ids = append(ids, c.ID)
	}
	pt.n++
	file := pt.write(datagateway.WriterSpec{DataPrefix: tbl.Location() + "/data/", FilePrefix: fmt.Sprintf("part-foreign%d", pt.n),
		Schema: keys.Schema(), TableSchema: tbl.Schema(), Table: "ns.tbl", FieldIDs: true}, keys)[0]
	b, err := iceberg.NewDataFileBuilder(*tbl.Metadata().PartitionSpecByID(0), iceberg.EntryContentEqDeletes, file.Path, iceberg.ParquetFile, nil, nil, nil, file.Rows, file.Bytes)
	if err != nil {
		pt.t.Fatal(err)
	}
	txn := tbl.NewTransaction()
	if err := txn.NewRowDelta(nil).AddDeletes(b.EqualityFieldIDs(ids).Build()).Commit(context.Background()); err != nil {
		pt.t.Fatal(err)
	}
	if _, err := txn.Commit(context.Background()); err != nil {
		pt.t.Fatal(err)
	}
}

func jsonBatch(t *testing.T, sc *arrow.Schema, rows string) arrow.RecordBatch {
	t.Helper()
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader(rows))
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// Deletes that no gateway writes: of the whole of a partitioned table, of a null
// key, and by a binary column, which is left to iceberg-go.
func TestReadForeignDeletes(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.Binary, Nullable: true},
	}, nil)
	column := func(i int) *arrow.Schema { return arrow.NewSchema(sc.Fields()[i:i+1], nil) }
	pt := newPartTable(t, sc)
	txn := pt.tbl.NewTransaction()
	if err := txn.UpdateSpec(true).AddField("name", iceberg.IdentityTransform{}, "").Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	pt.tbl = pt.reload()
	rows := `[{"id":1,"name":"a","b":"MQ=="},{"id":1,"name":"b","b":"Mg=="},{"id":2,"name":"a","b":"Mw=="},{"id":null,"name":"b","b":"NA=="},{"id":3,"name":"b","b":"NQ=="}]`
	pt.commit(pt.write(pt.spec(), jsonBatch(t, sc, rows)), icebergjob.WriteModeAppend)
	check := func(want ...string) {
		t.Helper()
		if got := pt.rows(); !slices.Equal(got, want) {
			t.Fatalf("rows %q, want %q", got, want)
		}
	}
	pt.foreignDelete(jsonBatch(t, column(0), `[{"id":1},{"id":null}]`))
	check("2|a|Mw==", "3|b|NQ==")
	pt.commit(pt.write(pt.spec(), jsonBatch(t, sc, rows)), icebergjob.WriteModeAppend)
	pt.upsert([]string{"id", "name"}, jsonBatch(t, sc, `[{"id":2,"name":"a","b":"Ng=="}]`))
	pt.foreignDelete(jsonBatch(t, column(2), `[{"b":"Mg=="},{"b":"NQ=="}]`))
	check("(null)|b|NA==", "1|a|MQ==", "2|a|Ng==")
}

// A read opens every delete file once however many data files it applies to, both
// with a window and with raw parts, and a delete applies to rows whose key the
// window does not look at.
func TestReadLoadsDeletesOnce(t *testing.T) {
	ctx := context.Background()
	pt := newPartTable(t, eventSchema)
	for i := range int64(4) {
		pt.commit(pt.write(pt.spec(), events(evRow{1, "a", day0}, evRow{2 + i, "b", day0 + i*dayMicros}, evRow{100, "c", 0})), icebergjob.WriteModeAppend)
	}
	pt.upsert([]string{"id"}, events(evRow{1, "new", day0}, evRow{3, "new", 0}))
	pt.upsert([]string{"id"}, events(evRow{4, "new", day0 + dayMicros}, evRow{50, "new", 0}))

	for _, tc := range []struct {
		spec datagateway.ReaderSpec
		want []evRow
	}{
		{datagateway.ReaderSpec{}, []evRow{{1, "new", day0}, {3, "new", 0}, {4, "new", day0 + dayMicros}, {50, "new", 0},
			{2, "b", day0}, {5, "b", day0 + 3*dayMicros}, {100, "c", 0}, {100, "c", 0}, {100, "c", 0}, {100, "c", 0}}},
		{datagateway.ReaderSpec{Window: &datagateway.ReadWindow{Column: "ts", From: time.UnixMicro(day0 + dayMicros)}},
			[]evRow{{4, "new", day0 + dayMicros}, {5, "b", day0 + 3*dayMicros}}},
	} {
		p := New(Config{Tables: &testTables{cat: pt.cat}})
		defer p.Close()
		var mu sync.Mutex
		opens := map[string]int{}
		load := p.loadIO
		p.loadIO = func(ctx context.Context, props map[string]string, location string) (iceio.IO, error) {
			fsys, err := load(ctx, props, location)
			return openedIO{fsys, func(name string) {
				mu.Lock()
				defer mu.Unlock()
				opens[name]++
			}}, err
		}
		tc.spec.Namespace, tc.spec.Table = "ns", "tbl"
		tr, err := p.OpenTableReader(ctx, tc.spec)
		if err != nil {
			t.Fatal(err)
		}
		part, err := tr.NextPart(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var recs []arrow.RecordBatch
		for {
			rec, err := part.Records.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if rec.NumRows() == 0 {
				t.Error("an empty batch")
			}
			recs = append(recs, rec)
		}
		if got, want := allRows(recs), allRows([]arrow.RecordBatch{events(tc.want...)}); !slices.Equal(got, want) {
			t.Errorf("rows\n%v\nwant\n%v", got, want)
		}
		deletes := 0
		for name, n := range opens {
			if strings.Contains(name, "-deletes") {
				deletes++
				if n != 2 { // to check its key types, and to load it
					t.Errorf("%s was opened %d times", name, n)
				}
			}
		}
		if deletes != 2 {
			t.Errorf("%d delete files were opened, want 2: %v", deletes, opens)
		}
	}
}

type openedIO struct {
	iceio.IO
	opened func(name string)
}

func (c openedIO) Open(name string) (iceio.File, error) {
	c.opened(name)
	return c.IO.Open(name)
}

func TestReadDeletesBudget(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.upsert([]string{"id"}, events(evRow{1, "a", 0}, evRow{2, "a", 0}))
	pt.upsert([]string{"id"}, events(evRow{1, "b", 0}, evRow{2, "b", 0}))
	read := func(budget int64) error {
		p := New(Config{Tables: &testTables{cat: pt.cat}, DeletedKeyBytes: budget})
		defer p.Close()
		tr, err := p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: "ns", Table: "tbl"})
		if err != nil {
			t.Fatal(err)
		}
		part, err := tr.NextPart(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for err == nil {
			_, err = part.Records.Next(context.Background())
		}
		return err
	}
	const need = 2 * (9 + icebergjob.DeletedKeyBytes - sha256.Size) // short keys are held as they are
	if err := read(need); !errors.Is(err, io.EOF) {
		t.Errorf("within the budget: %v", err)
	}
	if err := read(need - 1); err == nil || !strings.Contains(err.Error(), "compact the table with the iceberg-maintenance component") {
		t.Errorf("over the budget: %v", err)
	}
}

// Reads a table of 10 data files with deletes by 10 later upserts, of int64 keys
// or of 40-byte strings, that apply to all of them. "scan" has iceberg-go read a
// data file at a time, as the gateway did before it loaded the deletes itself.
// For the memory of a table at the limit of pending deletes run one case per
// process:
//
//	go test ./pkg/datagateway/goplane/ -run '^$' -bench 'ReadDeletes/string/2000000/gateway' -benchtime 1x
func BenchmarkReadDeletes(b *testing.B) {
	for _, key := range []string{"int64", "string"} {
		for _, deletes := range []int{200_000, 2_000_000} {
			b.Run(fmt.Sprint(key, "/", deletes), func(b *testing.B) {
				cat, p := deletesTable(b, key, deletes)
				defer p.Close()
				b.Run("scan", func(b *testing.B) {
					ctx := context.Background()
					resetPeakRSS()
					for b.Loop() {
						tbl, err := cat.LoadTable(ctx, table.Identifier{"ns", "tbl"})
						if err != nil {
							b.Fatal(err)
						}
						scan := tbl.Scan(table.WithMaxConcurrency(1))
						tasks, err := scan.PlanFiles(ctx)
						if err != nil {
							b.Fatal(err)
						}
						for _, task := range tasks {
							_, recs, err := scan.ReadTasks(ctx, []table.FileScanTask{task})
							if err != nil {
								b.Fatal(err)
							}
							for rec, err := range recs {
								if err != nil {
									b.Fatal(err)
								}
								rec.Release()
							}
						}
					}
					b.ReportMetric(peakRSSMiB(), "peak-RSS-MiB")
				})
				b.Run("gateway", func(b *testing.B) {
					ctx := context.Background()
					resetPeakRSS()
					for b.Loop() {
						tr, err := p.OpenTableReader(ctx, datagateway.ReaderSpec{Namespace: "ns", Table: "tbl"})
						if err != nil {
							b.Fatal(err)
						}
						part, err := tr.NextPart(ctx)
						if err != nil {
							b.Fatal(err)
						}
						for {
							rec, err := part.Records.Next(ctx)
							if errors.Is(err, io.EOF) {
								break
							}
							if err != nil {
								b.Fatal(err)
							}
							rec.Release()
						}
						b.ReportMetric(float64(tr.(*reader).deletes.Bytes())/(1<<20), "counted-MiB")
						tr.Close()
					}
					b.ReportMetric(peakRSSMiB(), "peak-RSS-MiB")
				})
			})
		}
	}
}

// resetPeakRSS makes peakRSSMiB leave out what was before, where Linux allows it.
func resetPeakRSS() {
	debug.FreeOSMemory()
	_ = os.WriteFile("/proc/self/clear_refs", []byte("5"), 0)
}

func deletesTable(b *testing.B, key string, deletes int) (*hadoop.Catalog, *Plane) {
	b.Helper()
	ctx := context.Background()
	cat, err := hadoop.NewCatalog("unit", b.TempDir(), nil)
	if err != nil {
		b.Fatal(err)
	}
	typ, arrowType := iceberg.Type(iceberg.PrimitiveTypes.Int64), arrow.DataType(arrow.PrimitiveTypes.Int64)
	if key == "string" {
		typ, arrowType = iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String
	}
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "k", Type: typ}, iceberg.NestedField{ID: 2, Name: "n", Type: iceberg.PrimitiveTypes.Int64})
	asc := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrowType}, {Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil)
	if err := cat.CreateNamespace(ctx, table.Identifier{"ns"}, nil); err != nil {
		b.Fatal(err)
	}
	tbl, err := cat.CreateTable(ctx, table.Identifier{"ns", "tbl"}, sc)
	if err != nil {
		b.Fatal(err)
	}
	p := New(Config{Tables: &testTables{cat: cat}})
	const files = 10
	per := deletes / files
	for file := range 2 * files { // data files, then upserts
		rec := array.NewRecordBuilder(memory.DefaultAllocator, asc)
		for i := range per {
			// The keys of every file and of every upsert are spread over all keys.
			n := int64(i*files + file%files)
			if key == "string" {
				rec.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("customer-%031d", n))
			} else {
				rec.Field(0).(*array.Int64Builder).Append(n)
			}
			rec.Field(1).(*array.Int64Builder).Append(int64(file))
		}
		batch := rec.NewRecordBatch()
		rec.Release()
		spec := datagateway.WriterSpec{DataPrefix: tbl.Location() + "/data/", FilePrefix: fmt.Sprintf("part-%d", file), Schema: asc, TableSchema: sc, Table: "ns.tbl"}
		mode, part := icebergjob.WriteModeAppend, &icebergjob.PartitionedFiles{}
		if file >= files {
			mode = icebergjob.WriteModeUpsert
			if spec.Keys, err = p.OpenKeySet(datagateway.KeySetSpec{Key: []string{"k"}, MaxKeys: int64(per), Table: "ns.tbl", TableSchema: sc,
				DataPrefix: spec.DataPrefix, FilePrefix: spec.FilePrefix + "-deletes"}); err != nil {
				b.Fatal(err)
			}
		}
		w, err := p.OpenTableWriter(ctx, spec)
		if err != nil {
			b.Fatal(err)
		}
		if err := w.Write(ctx, batch); err != nil {
			b.Fatal(err)
		}
		written, err := w.Close(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if spec.Keys != nil {
			dels, err := spec.Keys.WriteDeletes(ctx)
			if err != nil {
				b.Fatal(err)
			}
			written = append(written, dels...)
		}
		var paths []string
		for _, f := range written {
			paths = append(paths, f.Path)
			part.Tuples = append(part.Tuples, nil)
			if mode == icebergjob.WriteModeUpsert {
				part.EqualityIDs = append(part.EqualityIDs, f.EqualityIDs)
			}
		}
		if _, err := icebergjob.CommitTableFiles(ctx, cat, table.Identifier{"ns", "tbl"}, paths, part, mode, nil, fmt.Sprint(file)); err != nil {
			b.Fatal(err)
		}
	}
	return cat, p
}
