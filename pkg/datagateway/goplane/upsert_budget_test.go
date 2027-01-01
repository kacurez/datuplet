package goplane

import (
	"math/rand/v2"
	"runtime"
	"slices"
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
	k.maxBytes = minKeyChunk + 10*keyIndexBytes // the keys are 9 bytes each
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

// The budget of a key set bounds what it allocates, and long keys waste none of
// it: a chunk with room for less than one more key would be lost.
func TestUpsertKeyBudgetCountsAllocations(t *testing.T) {
	const width, n = 600 << 10, 40
	kept := func(k *keySet) (total int64) {
		for _, p := range k.order {
			for _, c := range p.chunks {
				total += int64(cap(c))
			}
		}
		return total + int64(len(k.seen))*keyIndexBytes
	}
	write := func(maxBytes int64, widths ...int) (*keySet, error) {
		pt := newPartTable(t, wideRows(1, 8, 0).Schema())
		keys, err := pt.openKeys(1<<20, "k")
		if err != nil {
			t.Fatal(err)
		}
		k := keys.(*keySet)
		k.maxBytes = maxBytes
		cols, _, err := newKeyColumns(k, pt.sch)
		if err != nil {
			t.Fatal(err)
		}
		for i, width := range widths {
			if err := cols.add(wideRowsFrom(i, 1, width, 0), nil, nil); err != nil {
				return k, err
			}
		}
		return k, nil
	}
	long := slices.Repeat([]int{width}, n)
	const budget = n * (width + 16<<10) // they fit, with little to spare
	k, err := write(budget, long...)
	if got := kept(k); err != nil || got > budget {
		t.Errorf("%d keys of %d KiB: %d KiB kept of %d KiB, %v", n, width>>10, got>>10, budget>>10, err)
	}
	var mixed []int
	for i := range 4000 {
		mixed = append(mixed, []int{20, 5 << 10, width, 200, 300 << 10}[i%5])
	}
	k, err = write(budget, mixed...)
	if got := kept(k); err == nil || got > budget || got < budget*9/10 {
		t.Errorf("keys of mixed lengths: %d KiB kept of %d KiB, %v", got>>10, budget>>10, err)
	}
}
