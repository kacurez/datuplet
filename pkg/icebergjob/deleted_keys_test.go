package icebergjob

import (
	"encoding/binary"
	"runtime"
	"strings"
	"testing"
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
