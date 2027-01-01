package icebergjob

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

// Changes committed between compaction's planning and its commit. It plans
// the six files of partition a (ids 0-5); partition b has one (id 100), which
// the last commit before planning added.
func TestCompactTableSuperseded(t *testing.T) {
	ctx := context.Background()
	commit := func(t *testing.T, tbl *icebergtable.Table, stage func(*icebergtable.Transaction) error) {
		t.Helper()
		txn := tbl.NewTransaction()
		if err := stage(txn); err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	all := []int64{0, 1, 2, 3, 4, 5}
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, fx *commitSharedFixture, ident icebergtable.Identifier)
		reason string
		rows   []int64
	}{
		{"input replaced at its path", func(t *testing.T, fx *commitSharedFixture, ident icebergtable.Identifier) {
			tbl := mustLoad(t, fx.cat, ident)
			data, _, err := currentSnapshotFiles(ctx, tbl)
			if err != nil {
				t.Fatal(err)
			}
			i := slices.IndexFunc(data, func(df iceberg.DataFile) bool { return strings.HasSuffix(df.FilePath(), "name=a/0.parquet") })
			commit(t, tbl, func(txn *icebergtable.Transaction) error { return txn.ReplaceFiles(ctx, data[i:i+1], nil, nil, nil) })
			path := writeRows(t, fx, ident, "name=a/0.parquet", []int64{7}, "a")
			if path != data[i].FilePath() {
				t.Fatalf("new file %s, want the path %s", path, data[i].FilePath())
			}
			if _, err := CommitTableFiles(ctx, fx.cat, ident, []string{path}, tuples("a"), WriteModeAppend, nil, "again"); err != nil {
				t.Fatal(err)
			}
		}, "was replaced by another file at the same path", append(all[1:6:6], 7, 100)},
		{"history since planning expired", func(t *testing.T, fx *commitSharedFixture, ident icebergtable.Identifier) {
			for id := int64(101); id <= 102; id++ {
				path := writeRows(t, fx, ident, fmt.Sprintf("name=b/%d.parquet", id), []int64{id}, "b")
				if _, err := CommitTableFiles(ctx, fx.cat, ident, []string{path}, tuples("b"), WriteModeAppend, nil, path); err != nil {
					t.Fatal(err)
				}
			}
			commit(t, mustLoad(t, fx.cat, ident), func(txn *icebergtable.Transaction) error {
				return txn.ExpireSnapshots(icebergtable.WithOlderThan(0), icebergtable.WithRetainLast(1), icebergtable.WithPostCommit(false))
			})
			if n := len(mustLoad(t, fx.cat, ident).Metadata().Snapshots()); n != 1 {
				t.Fatalf("%d snapshots after the expiry, want 1", n)
			}
		}, supersededHistory, append(all[:6:6], 100, 101, 102)},
		{"rolled back", func(t *testing.T, fx *commitSharedFixture, ident icebergtable.Identifier) {
			tbl := mustLoad(t, fx.cat, ident)
			commit(t, tbl, func(txn *icebergtable.Transaction) error {
				return txn.RollbackToSnapshot(*tbl.CurrentSnapshot().ParentSnapshotID)
			})
		}, supersededHistory, all},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
			ident := partTable(t, fx, "race", true, iceberg.Properties{icebergtable.PropertyFormatVersion: "2"})
			seed := func(file string, id int64, name string) {
				t.Helper()
				path := writeRows(t, fx, ident, file, []int64{id}, name)
				if _, err := CommitTableFiles(ctx, fx.cat, ident, []string{path}, tuples(name), WriteModeAppend, nil, file); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range all {
				seed(fmt.Sprintf("name=a/%d.parquet", id), id, "a")
			}
			seed("name=b/0.parquet", 100, "b")

			cat := &raceCatalog{Catalog: fx.cat, race: func() { tc.change(t, fx, ident) }}
			res, err := CompactTable(ctx, cat, ident, CompactOpts{}, nil, "k")
			if err != nil {
				t.Fatal(err)
			}
			if res.Status != CompactSuperseded || !strings.Contains(res.Reason, tc.reason) || cat.commits != 1 {
				t.Errorf("result %+v after %d commits, want SUPERSEDED: %s", res, cat.commits, tc.reason)
			}
			if got := scanIDs(t, mustLoad(t, fx.cat, ident)); !slices.Equal(got, tc.rows) {
				t.Errorf("rows %v, want %v", got, tc.rows)
			}
		})
	}
}
