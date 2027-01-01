package icebergjob

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

// DeletedKeyBytes is what admits an upsert: no key may take more, in the count
// that a read is limited by and in the heap.
func TestDeletedKeyBytes(t *testing.T) {
	for _, width := range []int{8, 31, 32, 200} {
		pad := []byte(strings.Repeat("x", width))
		var before, after runtime.MemStats
		runtime.GC()
		runtime.GC() // what other tests left, finalizers included
		runtime.ReadMemStats(&before)
		d, table := &DeletedKeys{}, &keyTable{last: map[string]int64{}}
		worst := 0.0
		for next := 100_000; len(table.last) < 1_000_000; next += next / 8 {
			for i := len(table.last); i < next; i++ {
				key := append([]byte(nil), pad...)
				binary.LittleEndian.PutUint64(key, uint64(i))
				if err := d.add(table, storedKey(key), 1); err != nil {
					t.Fatal(err)
				}
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			worst = max(worst, (float64(after.HeapAlloc)-float64(before.HeapAlloc))/float64(len(table.last)))
		}
		counted := float64(d.bytes) / float64(len(table.last))
		t.Logf("keys of %d bytes: %.0f bytes counted, at most %.1f in the heap", width, counted, worst)
		if counted > DeletedKeyBytes || worst > counted {
			t.Errorf("keys of %d bytes: %.1f bytes in the heap, %.0f counted, %d at most", width, worst, counted, DeletedKeyBytes)
		}
	}
}

// The keys are read a few pages at a time, not a row group: what is read before a
// key is counted is outside the budget. The keys here do not compress.
func TestReadKeysStreamsPages(t *testing.T) {
	const n, width = 8192, 8 << 10
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 7, Name: "k", Type: iceberg.PrimitiveTypes.String, Required: true})
	arrowSchema, err := icebergtable.SchemaToArrowSchema(sc, nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "keys.parquet")
	func() { // the rows are garbage when it returns
		b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer b.Release()
		random, key := rand.NewChaCha8([32]byte{}), make([]byte, width)
		for range n {
			_, _ = random.Read(key)
			b.Field(0).(*array.StringBuilder).BinaryBuilder.Append(key)
		}
		rec := b.NewRecordBatch()
		defer rec.Release()
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		w, err := pqarrow.NewFileWriter(arrowSchema, f, parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd)), pqarrow.DefaultWriterProps())
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Write(rec); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	pr, err := file.OpenParquetFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	groups, chunk := pr.NumRowGroups(), pr.MetaData().RowGroup(0).TotalCompressedSize()
	pr.Close()
	if groups != 1 || chunk < n*width*9/10 {
		t.Fatalf("precondition: %d row groups, the first of %d bytes", groups, chunk)
	}

	live := func() int64 {
		var m runtime.MemStats
		runtime.GC()
		runtime.GC() // empties the sync.Pools
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	base, most, rows := live(), int64(0), 0
	random, want := rand.NewChaCha8([32]byte{}), make([]byte, width)
	d := &DeletedKeys{schema: sc}
	if err := d.readKeys(t.Context(), iceio.LocalFS{}, path, []int{7}, func(key []byte) error {
		if rows%500 == 0 {
			most = max(most, live()-base)
		}
		rows++
		_, _ = random.Read(want)
		if _, got, rest, err := DecodeKeyValue(iceberg.PrimitiveTypes.String, key); err != nil || string(got) != string(want) || len(rest) > 0 {
			return fmt.Errorf("another key in row %d, %v", rows, err)
		}
		return nil
	}); err != nil || rows != n {
		t.Fatalf("%d rows, %v", rows, err)
	}
	t.Logf("a row group of %d MiB: %.1f MiB in the heap", chunk>>20, float64(most)/(1<<20))
	if most <= 0 || most > 40<<20 {
		t.Errorf("reading a row group of %d MiB took %.1f MiB", chunk>>20, float64(most)/(1<<20))
	}
}
