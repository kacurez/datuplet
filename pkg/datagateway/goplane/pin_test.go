package goplane

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

func TestCheckIncrement(t *testing.T) {
	// logged is a snapshot of a synthetic history, oldest first; the parent is
	// the one before it unless set.
	type logged struct {
		id, parent int64
		op         table.Operation
		props      iceberg.Properties
	}
	appends := []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpAppend}, {id: 3, op: table.OpAppend}}
	for _, tc := range []struct {
		name     string
		log      []logged
		from, to int64
		want     string // "" when the increment can be read
	}{
		{"appends", appends, 1, 3, ""},
		{"nothing new", appends, 3, 3, ""},
		{"compaction", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpAppend}, {id: 3, op: table.OpReplace,
			props: iceberg.Properties{"deleted-data-files": "2"}}, {id: 4, op: table.OpAppend}}, 1, 4, ""},
		{"overwrite", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpOverwrite}, {id: 3, op: table.OpDelete}}, 1, 3, "snapshot 2 (operation overwrite)"},
		{"delete", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpDelete}, {id: 3, op: table.OpAppend}}, 1, 3, "snapshot 2 (operation delete)"},
		{"unknown operation", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: "merge"}}, 1, 2, "snapshot 2 (operation merge)"},
		{"no summary", []logged{{id: 1, op: table.OpAppend}, {id: 2}}, 1, 2, "snapshot 2 does not say"},
		{"append with delete files", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpAppend,
			props: iceberg.Properties{"added-delete-files": "1"}}}, 1, 2, "snapshot 2 (operation append) has added-delete-files 1"},
		{"overwrite before the checkpoint", []logged{{id: 1, op: table.OpOverwrite}, {id: 2, op: table.OpOverwrite}, {id: 3, op: table.OpAppend}}, 2, 3, ""},
		{"checkpoint expired, its child kept", []logged{{id: 2, parent: 1, op: table.OpAppend}, {id: 3, op: table.OpAppend}}, 1, 3, "snapshot 1, up to which it was read, is expired"},
		{"snapshot in between expired", []logged{{id: 1, op: table.OpAppend}, {id: 3, parent: 2, op: table.OpAppend}}, 1, 3, "not in the history"},
		{"rolled back", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpAppend}, {id: 3, parent: 1, op: table.OpAppend}}, 2, 3, "not in the history"},
		{"rolled back to an earlier one", appends, 3, 2, "not in the history"},
		{"no snapshot any more", nil, 1, 0, "now has no snapshot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			byID := map[int64]*table.Snapshot{}
			var last int64
			for _, l := range tc.log {
				s := &table.Snapshot{SnapshotID: l.id}
				if l.parent != 0 {
					last = l.parent
				}
				if parent := last; parent != 0 {
					s.ParentSnapshotID = &parent
				}
				if l.op != "" {
					s.Summary = &table.Summary{Operation: l.op, Properties: l.props}
				}
				byID[l.id], last = s, l.id
			}
			err := checkIncrement(tc.from, tc.to, func(id int64) *table.Snapshot { return byID[id] })
			if got := fmt.Sprint(err); tc.want == "" && err != nil || !strings.Contains(got, tc.want) {
				t.Errorf("checkIncrement = %v, want %q", err, tc.want)
			}
		})
	}
}

// A pinned table's readers see it as it was; an increment has the rows appended
// after its start, served raw or decoded like any others.
func TestPinnedReader(t *testing.T) {
	ctx := context.Background()
	f := newTable(t, readSchema, nil)
	pin := func() datagateway.PinnedTable {
		t.Helper()
		p, err := f.p.PinTable(ctx, "ns", "tbl")
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	read := func(p datagateway.PinnedTable, from int64, raw bool) (datagateway.TableReader, []partSummary) {
		t.Helper()
		r, err := p.OpenReader(ctx, datagateway.ReaderSpec{Namespace: "ns", Table: "tbl", RawParquet: raw, FromSnapshotID: from})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		return r, readParts(t, r)
	}

	if empty := pin(); empty.SnapshotID() != 0 || empty.CheckIncrement(1) == nil {
		t.Errorf("a table without snapshots: %d, %v", empty.SnapshotID(), empty.CheckIncrement(1))
	}
	f.addFiles(f.writeFile(0, 3, 0))
	first := pin()
	f.addFiles(f.writeFile(3, 2, 0))
	f.addFiles(f.writeFile(5, 1, 0))
	last := pin()
	if err := last.CheckIncrement(first.SnapshotID()); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []bool{true, false} {
		kind := map[bool]string{true: "raw", false: "decoded"}[raw]
		for _, tc := range []struct {
			pin  datagateway.PinnedTable
			from int64
			want []int64
		}{
			{first, 0, []int64{0, 1, 2}},
			{last, 0, []int64{0, 1, 2, 3, 4, 5}},
			{last, first.SnapshotID(), []int64{3, 4, 5}},
		} {
			_, parts := read(tc.pin, tc.from, raw)
			ids := allIDs(parts)
			slices.Sort(ids)
			if !slices.Equal(ids, tc.want) || parts[0].kind != kind {
				t.Errorf("from %d, raw %v: %v (%s), want %v", tc.from, raw, ids, kinds(parts), tc.want)
			}
		}
	}

	r, err := last.OpenReader(ctx, datagateway.ReaderSpec{Namespace: "ns", Table: "tbl", FromSnapshotID: last.SnapshotID()})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Schema().NumFields() != 2 {
		t.Errorf("schema of an empty increment: %s", r.Schema())
	}
	if part, err := r.NextPart(ctx); err != io.EOF {
		t.Errorf("an empty increment has a part: %+v, %v", part, err)
	}

	f.deleteWhere(iceberg.EqualTo(iceberg.Reference("id"), int64(0)))
	if err := pin().CheckIncrement(last.SnapshotID()); err == nil {
		t.Error("an increment over deleted rows is accepted")
	}
}
