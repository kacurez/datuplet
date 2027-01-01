package icebergjob

import (
	"context"
	"fmt"
	"math"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

const totalEqualityDeletes = "total-equality-deletes"

// deletesFile returns the metadata of an equality delete file with n records.
func deletesFile(t *testing.T, tbl *icebergtable.Table, n int64) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentEqDeletes, fmt.Sprintf("%s/data/deletes-%d.parquet", tbl.Location(), n), iceberg.ParquetFile, nil, nil, nil, n, 100)
	if err != nil {
		t.Fatal(err)
	}
	return b.EqualityFieldIDs([]int{1}).Build()
}

// openedIO records the files opened through it.
type openedIO struct {
	iceio.IO
	mu     *sync.Mutex
	opened *[]string
}

func (c openedIO) Open(name string) (iceio.File, error) {
	c.mu.Lock()
	*c.opened = append(*c.opened, name)
	c.mu.Unlock()
	return c.IO.Open(name)
}

// A parent snapshot whose summary has no total makes the total of the next one
// too small.
func TestPendingDeletesWithoutTotal(t *testing.T) {
	ctx := context.Background()
	fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
	ident := partTable(t, fx, "nototal", false, iceberg.Properties{icebergtable.PropertyFormatVersion: "2"})
	appendRow := func(id int64) {
		t.Helper()
		key := fmt.Sprintf("append-%d", id)
		path := writeRows(t, fx, ident, key+".parquet", []int64{id}, "a")
		if _, err := CommitTableFiles(ctx, fx.cat, ident, []string{path}, nil, WriteModeAppend, nil, key); err != nil {
			t.Fatal(err)
		}
	}
	appendRow(1)
	load := func() *icebergtable.Table {
		t.Helper()
		return mustLoad(t, fx.cat, ident)
	}
	add := func(n int64) {
		t.Helper()
		txn := load().NewTransaction()
		if err := txn.NewRowDelta(nil).AddDeletes(deletesFile(t, load(), n)).Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	check := func(step string, want int64) {
		t.Helper()
		if n, err := CheckPendingDeletes(ctx, load(), math.MaxInt64); err != nil || n != want {
			t.Errorf("%s: CheckPendingDeletes = %d, %v, want %d", step, n, err, want)
		}
	}
	check("no deletes", 0)
	add(1_900_000)
	path := strings.TrimPrefix(load().MetadataLocation(), "file://")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stripped := regexp.MustCompile(`"total-equality-deletes":\s*"1900000",?`).ReplaceAll(raw, nil)
	if err := os.WriteFile(path, stripped, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok := load().CurrentSnapshot().Summary.Properties[totalEqualityDeletes]; ok {
		t.Fatalf("precondition: the total is %q", got)
	}
	check("without a total", 1_900_000)
	add(10)
	if got := load().CurrentSnapshot().Summary.Properties[totalEqualityDeletes]; got != "10" {
		t.Fatalf("precondition: the total after a snapshot without one is %q", got)
	}
	check("after a snapshot without a total", 1_900_010)
	appendRow(2)
	check("after an append", 1_900_010)

	// Only the manifest list and the two delete manifests are read.
	var mu sync.Mutex
	var opened []string
	tbl := load()
	counted := icebergtable.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), func(ctx context.Context) (iceio.IO, error) {
		fs, err := tbl.FS(ctx)
		return openedIO{fs, &mu, &opened}, err
	}, fx.cat)
	if n, err := CheckPendingDeletes(ctx, counted, math.MaxInt64); err != nil || n != 1_900_010 || len(opened) != 3 {
		t.Errorf("CheckPendingDeletes = %d, %v", n, err)
		t.Errorf("read %v", opened)
	}
}

// manyDeleteManifests returns a table with n delete manifests of one record
// each, and the files that are opened through it.
func manyDeleteManifests(t *testing.T, n int) (*icebergtable.Table, func() (lists, manifests int)) {
	t.Helper()
	ctx := context.Background()
	fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
	ident := partTable(t, fx, "many", false, iceberg.Properties{
		icebergtable.PropertyFormatVersion: "2", icebergtable.ManifestMergeEnabledKey: "false",
	})
	path := writeRows(t, fx, ident, "rows.parquet", []int64{1}, "a")
	if _, err := CommitTableFiles(ctx, fx.cat, ident, []string{path}, nil, WriteModeAppend, nil, "append"); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		tbl := mustLoad(t, fx.cat, ident)
		txn := tbl.NewTransaction()
		file, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentEqDeletes, fmt.Sprintf("%s/data/deletes-%d.parquet", tbl.Location(), i), iceberg.ParquetFile, nil, nil, nil, 1, 100)
		if err != nil {
			t.Fatal(err)
		}
		if err := txn.NewRowDelta(nil).AddDeletes(file.EqualityFieldIDs([]int{1}).Build()).Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var opened []string
	tbl := mustLoad(t, fx.cat, ident)
	counted := icebergtable.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), func(ctx context.Context) (iceio.IO, error) {
		fs, err := tbl.FS(ctx)
		return openedIO{fs, &mu, &opened}, err
	}, fx.cat)
	return counted, func() (lists, manifests int) {
		for _, name := range opened {
			if strings.Contains(name, "/snap-") {
				lists++
			} else {
				manifests++
			}
		}
		opened = nil
		return lists, manifests
	}
}

// A check reads the manifest list once, and no more delete manifests than it
// takes to pass the limit.
func TestPendingDeletesStopsAtTheLimit(t *testing.T) {
	const n = 40
	tbl, opened := manyDeleteManifests(t, n)
	for _, tc := range []struct {
		max, want    int64
		maxManifests int
	}{
		{max: math.MaxInt64, want: n, maxManifests: n + 1}, // and the data manifest
		{max: 0, maxManifests: deleteManifestReaders},
		{max: -1, maxManifests: 0},
	} {
		got, err := CheckPendingDeletes(context.Background(), tbl, tc.max)
		if err != nil {
			t.Fatal(err)
		}
		if tc.max == math.MaxInt64 && got != tc.want || tc.max >= 0 && tc.max < n && (got <= tc.max || got > n) {
			t.Errorf("max %d: pending = %d", tc.max, got)
		}
		if lists, manifests := opened(); lists != 1 || manifests > tc.maxManifests {
			t.Errorf("max %d: read %d manifest lists and %d manifests, want 1 and at most %d", tc.max, lists, manifests, tc.maxManifests)
		}
	}
}
