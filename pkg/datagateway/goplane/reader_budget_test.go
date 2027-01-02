package goplane

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// wideKey returns the i-th key of width bytes, which does not compress.
func wideKey(i, width int) string {
	var seed [32]byte
	binary.LittleEndian.PutUint64(seed[:], uint64(i))
	raw := make([]byte, width)
	_, _ = rand.NewChaCha8(seed).Read(raw)
	return (fmt.Sprintf("%08d", i) + base64.RawStdEncoding.EncodeToString(raw))[:width]
}

// wideRows has n rows whose key k is a distinct string of width bytes.
func wideRows(n, width, v int) arrow.RecordBatch { return wideRowsFrom(0, n, width, v) }

func wideRowsFrom(from, n, width, v int) arrow.RecordBatch {
	sc := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.BinaryTypes.String}, {Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for i := range n {
		b.Field(0).(*array.StringBuilder).Append(wideKey(from+i, width))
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
	runtime.GC() // empties the sync.Pools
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

// inOwnProcess runs the calling test, whose heap is measured, alone in a new
// process and returns false; in that process it returns true. The garbage that
// peakHeap sees grows with the whole heap, so 100 MiB left by other tests are more
// than a limit here allows.
func inOwnProcess(t *testing.T) bool {
	t.Helper()
	const env = "GOPLANE_HEAP_TEST"
	if os.Getenv(env) != "" {
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.v", "-test.count=1", "-test.run=^"+strings.ReplaceAll(t.Name(), "/", "$/^")+"$")
	cmd.Env = append(os.Environ(), env+"=1")
	out, err := cmd.CombinedOutput()
	t.Logf("%s", out)
	if err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Errorf("in its own process: %v", err)
	}
	return false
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
	if !inOwnProcess(t) {
		return
	}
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

// partitionRows has perPart rows in each of parts partitions p, with distinct keys k.
func partitionRows(parts, perPart, width, v int) arrow.RecordBatch {
	sc := arrow.NewSchema([]arrow.Field{{Name: "p", Type: arrow.BinaryTypes.String}, {Name: "k", Type: arrow.BinaryTypes.String}, {Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for p := range parts {
		for i := range perPart {
			b.Field(0).(*array.StringBuilder).Append(fmt.Sprintf("p%02d", p))
			b.Field(1).(*array.StringBuilder).Append(wideKey(p*1_000_000+i, width))
			b.Field(2).(*array.Int64Builder).Append(int64(v))
		}
	}
	return b.NewRecordBatch()
}

// A compaction holds the deleted keys of one partition at a time, not those of
// the table: it is how a table gets readable again.
func TestCompactReleasesPartitionKeys(t *testing.T) {
	const parts, perPart, width = 12, 50_000, 40
	const each = perPart * icebergjob.DeletedKeyBytes
	table := func(t *testing.T) *ptab {
		first := partitionRows(parts, 1, width, 0)
		pt := newPartTable(t, first.Schema(), lakekeeper.PartitionField{SourceColumn: "p", Transform: "identity"})
		pt.commit(pt.write(pt.spec(), first), icebergjob.WriteModeAppend)
		pt.deleteKeys(partitionRows(parts, perPart, width, 1), partitionRows(1, 1, width, 1), "p", "k")
		return pt
	}
	t.Run("heap", func(t *testing.T) {
		if !inOwnProcess(t) {
			return
		}
		pt := table(t)
		var res *icebergjob.CompactResult
		grew := peakHeap(func() { res = pt.compact(icebergjob.CompactOpts{}) })
		if res.Status != icebergjob.CompactCompacted || res.DeletesRemoved != parts || res.Groups != parts {
			t.Errorf("CompactTable = %+v", res)
		}
		t.Logf("%d partitions with %.1f MiB of keys each: %.1f MiB", parts, float64(each)/(1<<20), float64(grew)/(1<<20))
		if grew > 5*each {
			t.Errorf("the compaction took %d MiB", grew>>20)
		}
	})
	t.Run("budget", func(t *testing.T) {
		pt := table(t)
		before := pt.reload().CurrentSnapshot().SnapshotID
		_, err := icebergjob.CompactTable(context.Background(), pt.cat, pt.ident, icebergjob.CompactOpts{DeletedKeyBytes: each / 2}, nil, "small")
		if !errors.Is(err, icebergjob.ErrDeletedKeyBudget) || !strings.Contains(err.Error(), icebergjob.CompactDeletedKeyBytesEnv) {
			t.Errorf("half the memory for one partition: %v", err)
		}
		if after := pt.reload().CurrentSnapshot().SnapshotID; after != before {
			t.Errorf("snapshot %d, want %d still", after, before)
		}
		if res := pt.compact(icebergjob.CompactOpts{DeletedKeyBytes: each * 3 / 2}); res.Status != icebergjob.CompactCompacted || res.DeletesRemoved != parts {
			t.Errorf("CompactTable = %+v", res)
		}
	})
}
