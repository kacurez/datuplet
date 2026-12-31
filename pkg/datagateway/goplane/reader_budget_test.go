package goplane

import (
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// wideRows has n rows whose key k is a distinct string of width bytes.
func wideRows(n, width, v int) arrow.RecordBatch {
	sc := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.BinaryTypes.String}, {Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for i := range n {
		b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("%08d", i) + strings.Repeat("x", width-8))
		b.Field(1).(*array.Int64Builder).Append(int64(v))
	}
	return b.NewRecordBatch()
}

// peakHeap returns by how many bytes the heap grew at most during fn. Garbage is
// collected early: how much there is depends on the heap that other tests left.
func peakHeap(fn func()) uint64 {
	defer debug.SetGCPercent(debug.SetGCPercent(10))
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	base := m.HeapAlloc
	var peak atomic.Uint64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			peak.Store(max(peak.Load(), m.HeapAlloc))
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	fn()
	close(stop)
	<-done
	return peak.Load() - min(base, peak.Load())
}

// deleteKeys commits the equality deletes of an upsert of rows, with instead as its
// only new row.
func (pt *ptab) deleteKeys(rows, instead arrow.RecordBatch, key ...string) {
	pt.t.Helper()
	keys, err := pt.openKeys(rows.NumRows(), key...)
	if err != nil {
		pt.t.Fatal(err)
	}
	spec := pt.spec()
	spec.Keys = keys
	pt.write(spec, rows)
	deletes, err := keys.WriteDeletes(context.Background())
	if err != nil {
		pt.t.Fatal(err)
	}
	if err := pt.commitUpsert(append(pt.write(pt.spec(), instead), deletes...)); err != nil {
		pt.t.Fatal(err)
	}
}

// Deleted keys that a gateway accepts can be read and compacted, however wide
// they are, in a memory that their number bounds: these are 312 MiB.
func TestReadWideDeletedKeys(t *testing.T) {
	const n, width = 40_000, 8 << 10
	first := wideRows(100, width, 0)
	pt := newPartTable(t, first.Schema())
	pt.commit(pt.write(pt.spec(), first), icebergjob.WriteModeAppend)
	pt.deleteKeys(wideRows(n, width, 1), wideRows(1, 8, 1), "k")
	const most = 100 << 20
	grew := peakHeap(func() {
		if rows, err := pt.gatewayRows(); err != nil || len(rows) != 1 {
			t.Errorf("%d rows, %v; want 1", len(rows), err)
		}
	})
	t.Logf("read: %d MiB", grew>>20)
	if grew > most {
		t.Errorf("the read took %d MiB", grew>>20)
	}
	grew = peakHeap(func() {
		if res := pt.compact(icebergjob.CompactOpts{}); res.Status != icebergjob.CompactCompacted || res.DeletesRemoved != 1 {
			t.Errorf("CompactTable = %+v", res)
		}
	})
	t.Logf("compaction: %d MiB", grew>>20)
	if grew > most {
		t.Errorf("the compaction took %d MiB", grew>>20)
	}
}
