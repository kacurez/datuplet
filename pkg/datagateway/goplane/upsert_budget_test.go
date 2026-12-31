package goplane

import (
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"
)

// The budget of a key set counts the hash index, not only the keys.
func TestUpsertKeyBudgetCountsTheIndex(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	keys, err := pt.openKeys(1000, "id")
	if err != nil {
		t.Fatal(err)
	}
	k := keys.(*keySet)
	const encoded = 9 // a long
	k.maxBytes = 10 * (encoded + keyIndexBytes)
	spec := pt.spec()
	spec.Keys = keys
	w := openWriter(t, pt.p, spec)
	defer w.Abort()
	var rows []evRow
	for id := range int64(11) {
		rows = append(rows, evRow{id, "a", 0})
	}
	err = w.Write(t.Context(), events(rows...))
	if err == nil {
		_, err = w.Close(t.Context())
	}
	if err == nil || !strings.Contains(err.Error(), "the limit for what is kept in memory") || k.Len() != 10 {
		t.Errorf("11 keys in a budget for 10: %d kept, %v", k.Len(), err)
	}
}

// keyIndexBytes is at least what the hash index takes per key, whatever its fill.
func TestKeyIndexBytes(t *testing.T) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC() // empties the sync.Pools of earlier tests
	runtime.ReadMemStats(&before)
	seen := map[uint64]keyRef{}
	worst := 0.0
	for next := 200_000; len(seen) < 1_000_000; next += next / 16 {
		for len(seen) < next {
			seen[rand.Uint64()] = keyRef{}
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		worst = max(worst, float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/float64(len(seen)))
	}
	runtime.KeepAlive(seen)
	t.Logf("at most %.1f bytes per key", worst)
	if worst > keyIndexBytes {
		t.Errorf("the index takes %.1f bytes per key, budgeted %d", worst, keyIndexBytes)
	}
}
