package goplane

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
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
	pure := iceberg.Properties{"added-delete-files": "0", "deleted-data-files": "0"}
	appends := []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpAppend, props: pure}, {id: 3, op: table.OpAppend, props: pure}}
	for _, tc := range []struct {
		name     string
		log      []logged
		from, to int64
		want     string // "" when the increment can be read
	}{
		{"appends", appends, 1, 3, ""},
		{"nothing new", appends, 3, 3, ""},
		{"compaction", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpAppend, props: pure}, {id: 3, op: table.OpReplace,
			props: iceberg.Properties{"deleted-data-files": "2"}}, {id: 4, op: table.OpAppend, props: pure}}, 1, 4, ""},
		{"overwrite", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpOverwrite}, {id: 3, op: table.OpDelete}}, 1, 3, "snapshot 2 (operation overwrite)"},
		{"delete", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpDelete}, {id: 3, op: table.OpAppend}}, 1, 3, "snapshot 2 (operation delete)"},
		{"unknown operation", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: "merge"}}, 1, 2, "snapshot 2 (operation merge)"},
		{"no summary", []logged{{id: 1, op: table.OpAppend}, {id: 2}}, 1, 2, "snapshot 2 does not say"},
		{"append with delete files", []logged{{id: 1, op: table.OpAppend}, {id: 2, op: table.OpAppend,
			props: iceberg.Properties{"added-delete-files": "1"}}}, 1, 2, "snapshot 2 (operation append) has added-delete-files 1"},
		{"overwrite before the checkpoint", []logged{{id: 1, op: table.OpOverwrite}, {id: 2, op: table.OpOverwrite}, {id: 3, op: table.OpAppend, props: pure}}, 2, 3, ""},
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
			err, failed := checkIncrement(tc.from, tc.to, func(id int64) *table.Snapshot { return byID[id] },
				nil) // the summaries tell
			if failed != nil {
				t.Fatal(failed)
			}
			if got := fmt.Sprint(err); tc.want == "" && err != nil || !strings.Contains(got, tc.want) {
				t.Errorf("checkIncrement = %v, want %q", err, tc.want)
			}
		})
	}
}

// uncountedManifest writes a manifest of snapshot by with one entry. Its list
// entry has no counts.
func uncountedManifest(t *testing.T, name string, by int64, status iceberg.ManifestEntryStatus) iceberg.ManifestFile {
	t.Helper()
	spec := *iceberg.UnpartitionedSpec
	df, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, "a.parquet", iceberg.ParquetFile, nil, nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := iceberg.WriteManifest(name, &buf, 1, spec, readSchema, by,
		[]iceberg.ManifestEntry{iceberg.NewManifestEntry(status, &by, nil, nil, df.Build())}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return iceberg.NewManifestFile(1, name, int64(buf.Len()), 0, by).AddedFiles(-1).ExistingFiles(-1).DeletedFiles(-1).Build()
}

// An append whose summary has no counters is checked by its manifests.
func TestCheckIncrementWithoutCounters(t *testing.T) {
	const parent, self = int64(1), int64(2)
	fsys := iceio.LocalFS{}
	seq := int64(2)
	path := func(t *testing.T) string { return filepath.Join(t.TempDir(), "m.avro") }
	manifest := func(content iceberg.ManifestContent, by int64, added, deleted int32) func(*testing.T) iceberg.ManifestFile {
		return func(*testing.T) iceberg.ManifestFile {
			return iceberg.NewManifestFile(2, "unread.avro", 1, 0, by).Content(content).
				AddedFiles(added).ExistingFiles(1).DeletedFiles(deleted).SequenceNum(seq, seq).Build()
		}
	}
	uncounted := func(status iceberg.ManifestEntryStatus) func(*testing.T) iceberg.ManifestFile {
		return func(t *testing.T) iceberg.ManifestFile { return uncountedManifest(t, path(t), self, status) }
	}
	for _, tc := range []struct {
		name     string
		version  int
		manifest func(*testing.T) iceberg.ManifestFile
		want     string
	}{
		{"new data", 2, manifest(iceberg.ManifestContentData, self, 1, 0), ""},
		{"new delete files", 2, manifest(iceberg.ManifestContentDeletes, self, 1, 0), "added delete files"},
		{"earlier delete files", 2, manifest(iceberg.ManifestContentDeletes, parent, 1, 0), ""},
		{"removed data", 2, manifest(iceberg.ManifestContentData, self, 0, 1), "removed files"},
		{"no counts, new data", 1, uncounted(iceberg.EntryStatusADDED), ""},
		{"no counts, removed data", 1, uncounted(iceberg.EntryStatusDELETED), "removed files"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list := path(t)
			var buf bytes.Buffer
			from := parent
			if err := iceberg.WriteManifestList(tc.version, &buf, self, &from, &seq, 0, []iceberg.ManifestFile{tc.manifest(t)}); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(list, buf.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
			log := map[int64]*table.Snapshot{
				parent: {SnapshotID: parent, Summary: &table.Summary{Operation: table.OpAppend}},
				self:   {SnapshotID: self, ParentSnapshotID: &from, ManifestList: list, Summary: &table.Summary{Operation: table.OpAppend}},
			}
			lookup := func(id int64) *table.Snapshot { return log[id] }
			unusable, err := checkIncrement(parent, self, lookup, fsys)
			if err != nil || (unusable == nil) != (tc.want == "") || tc.want != "" && !strings.Contains(unusable.Error(), tc.want) {
				t.Errorf("checkIncrement = %v, %v; want %q", unusable, err, tc.want)
			}
			// What cannot be read is not a rewrite.
			if err := os.Remove(list); err != nil {
				t.Fatal(err)
			}
			if unusable, err := checkIncrement(parent, self, lookup, fsys); unusable != nil || err == nil {
				t.Errorf("without the manifest list: %v, %v", unusable, err)
			}
		})
	}
}

// longRange returns a pinned table with n appends without counters after
// snapshot 1. The manifest list of each names all manifests so far.
func longRange(tb testing.TB, p *Plane, n int) *pinnedTable {
	tb.Helper()
	dir := tb.TempDir()
	b, err := table.NewMetadataBuilder(2)
	if err != nil {
		tb.Fatal(err)
	}
	must := func(err error) {
		tb.Helper()
		if err != nil {
			tb.Fatal(err)
		}
	}
	must(b.AddSchema(readSchema))
	must(b.SetCurrentSchemaID(-1))
	must(b.AddPartitionSpec(iceberg.UnpartitionedSpec, true))
	must(b.SetDefaultSpecID(-1))
	must(b.AddSortOrder(&table.UnsortedSortOrder))
	must(b.SetDefaultSortOrderID(-1))
	must(b.SetLoc(dir))
	var manifests []iceberg.ManifestFile
	start := time.Now().UnixMilli()
	for id := int64(1); id <= int64(n)+1; id++ {
		manifests = append(manifests, iceberg.NewManifestFile(2, fmt.Sprintf("%s/m%d.avro", dir, id), 1, 0, id).
			Content(iceberg.ManifestContentData).AddedFiles(1).ExistingFiles(0).DeletedFiles(0).SequenceNum(id, id).Build())
		s := &table.Snapshot{SnapshotID: id, SequenceNumber: id, TimestampMs: start + id, ManifestList: fmt.Sprintf("%s/l%d.avro", dir, id),
			Summary: &table.Summary{Operation: table.OpAppend}}
		if id > 1 {
			parent := id - 1
			s.ParentSnapshotID = &parent
		}
		var buf bytes.Buffer
		must(iceberg.WriteManifestList(2, &buf, id, s.ParentSnapshotID, &id, 0, manifests))
		must(os.WriteFile(s.ManifestList, buf.Bytes(), 0o600))
		must(b.AddSnapshot(s))
		must(b.SetSnapshotRef(table.MainBranch, id, table.BranchRef))
	}
	meta, err := b.Build()
	must(err)
	return &pinnedTable{p: p, t: table.New(table.Identifier{"ns", "long"}, meta, dir+"/meta.json", nil, nil)}
}

// A long range of appends without counters is read with one IO, and the walk
// ends with its context.
func TestCheckIncrementLongRange(t *testing.T) {
	p := New(Config{})
	t.Cleanup(func() { _ = p.Close() })
	calls := recordIO(p)
	pt := longRange(t, p, 300)
	if unusable, err := pt.CheckIncrement(context.Background(), 1); unusable != nil || err != nil {
		t.Fatalf("CheckIncrement = %v, %v", unusable, err)
	}
	if n := len(calls()); n != 1 {
		t.Errorf("%d IOs opened, want 1", n)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if unusable, err := pt.CheckIncrement(ctx, 1); unusable != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v, %v", unusable, err)
	}
}

// slowIO takes as long as slow says to open a file, and checks that the
// credentials were valid for minCredsValidity when it began to.
type slowIO struct {
	iceio.LocalFS
	t       *testing.T
	expires time.Time
	slow    func(name string) time.Duration
}

func (s slowIO) Open(name string) (iceio.File, error) {
	if left := time.Until(s.expires); left < minCredsValidity {
		s.t.Errorf("%s opened with credentials valid for %s", filepath.Base(name), left)
	}
	time.Sleep(s.slow(name))
	return s.LocalFS.Open(name)
}

// ttlCreds vends credentials valid for ttl, and the same until Invalidate.
type ttlCreds struct {
	ttl time.Duration
	cur catalogwriter.Creds
}

func (c *ttlCreds) Get(context.Context) (catalogwriter.Creds, error) {
	if c.cur == nil {
		c.cur = s3creds("k", time.Time{}, time.Now().Add(c.ttl))
	}
	return c.cur, nil
}

func (c *ttlCreds) Invalidate() { c.cur = nil }

// Every manifest list and manifest is opened with credentials that are valid
// long enough, and an IO is reused while its are.
func TestCheckIncrementCredsValidity(t *testing.T) {
	for _, tc := range []struct {
		name                string
		ttl, list, manifest time.Duration // validity; how long a list and a manifest take
		snapshots           int64
		ios                 int
	}{
		{"121 s left, then 59 s later", 121 * time.Second, 0, 59 * time.Second, 2, 2},
		{"slow list before its manifest", 5 * time.Minute, 4 * time.Minute, 0, 1, 2},
		{"slow manifest before the next", 5 * time.Minute, 0, 4 * time.Minute, 2, 2},
		{"long valid", time.Hour, time.Minute, time.Minute, 5, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// Appends without counts anywhere: each has a list and a manifest to open.
				dir := t.TempDir()
				log := map[int64]*table.Snapshot{1: {SnapshotID: 1, Summary: &table.Summary{Operation: table.OpAppend}}}
				for id := int64(2); id <= tc.snapshots+1; id++ {
					parent, seq := id-1, id
					m := uncountedManifest(t, fmt.Sprintf("%s/m%d.avro", dir, id), id, iceberg.EntryStatusADDED)
					var buf bytes.Buffer
					if err := iceberg.WriteManifestList(1, &buf, id, &parent, &seq, 0, []iceberg.ManifestFile{m}); err != nil {
						t.Fatal(err)
					}
					list := fmt.Sprintf("%s/l%d.avro", dir, id)
					if err := os.WriteFile(list, buf.Bytes(), 0o600); err != nil {
						t.Fatal(err)
					}
					log[id] = &table.Snapshot{SnapshotID: id, ParentSnapshotID: &parent, ManifestList: list, Summary: &table.Summary{Operation: table.OpAppend}}
				}
				creds := &ttlCreds{ttl: tc.ttl}
				ios, opens := 0, 0
				fsys := &walkIO{ctx: context.Background(), creds: creds, location: dir, load: func(context.Context, map[string]string, string) (iceio.IO, error) {
					ios++
					return slowIO{t: t, expires: creds.cur.ExpiresAt(), slow: func(name string) time.Duration {
						opens++
						if strings.HasPrefix(filepath.Base(name), "l") {
							return tc.list
						}
						return tc.manifest
					}}, nil
				}}
				unusable, err := checkIncrement(1, tc.snapshots+1, func(id int64) *table.Snapshot { return log[id] }, fsys)
				if unusable != nil || err != nil {
					t.Fatalf("checkIncrement = %v, %v", unusable, err)
				}
				if want := int(2 * tc.snapshots); opens != want {
					t.Errorf("%d files opened, want %d", opens, want)
				}
				if ios != tc.ios {
					t.Errorf("%d IOs opened, want %d", ios, tc.ios)
				}
			})
		})
	}
}

func BenchmarkCheckIncrementLongRange(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			p := New(Config{})
			defer p.Close()
			pt := longRange(b, p, n)
			for b.Loop() {
				if unusable, err := pt.CheckIncrement(context.Background(), 1); unusable != nil || err != nil {
					b.Fatal(unusable, err)
				}
			}
		})
	}
}

func TestOtherWriter(t *testing.T) {
	by := func(pipeline, component, mode string) iceberg.Properties {
		return iceberg.Properties{"datuplet.pipeline": pipeline, "datuplet.component": component, "datuplet.write-mode": mode}
	}
	own, other := by("p", "c", "append"), by("p", "d", "append")
	type made struct {
		op    table.Operation
		props iceberg.Properties
	}
	for _, tc := range []struct {
		name string
		log  []made // oldest first
		want string
	}{
		{"none", nil, ""},
		{"own", []made{{table.OpAppend, own}, {table.OpAppend, own}}, ""},
		{"another component", []made{{table.OpAppend, other}, {table.OpAppend, own}}, `component "d" of pipeline "p" (snapshot 1)`},
		{"another pipeline", []made{{table.OpAppend, own}, {table.OpOverwrite, by("q", "c", "replace")}}, `component "c" of pipeline "q" (snapshot 2)`},
		{"another engine", []made{{table.OpAppend, nil}, {table.OpAppend, own}}, "an unknown writer (snapshot 1)"},
		{"replaced since", []made{{table.OpAppend, other}, {table.OpOverwrite, by("p", "c", "replace")}, {table.OpAppend, own}}, ""},
		{"compaction and deletes", []made{{table.OpAppend, own}, {table.OpReplace, nil}, {table.OpDelete, nil}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := map[int64]*table.Snapshot{}
			for i, m := range tc.log {
				s := &table.Snapshot{SnapshotID: int64(i + 1), Summary: &table.Summary{Operation: m.op, Properties: m.props}}
				if parent := int64(i); parent != 0 {
					s.ParentSnapshotID = &parent
				}
				log[s.SnapshotID] = s
			}
			if got := otherWriter(int64(len(tc.log)), "p", "c", func(id int64) *table.Snapshot { return log[id] }); got != tc.want {
				t.Errorf("otherWriter = %q, want %q", got, tc.want)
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

	check := func(p datagateway.PinnedTable, from int64) error {
		t.Helper()
		unusable, err := p.CheckIncrement(ctx, from)
		if err != nil {
			t.Fatal(err)
		}
		return unusable
	}

	if empty := pin(); empty.SnapshotID() != 0 || check(empty, 1) == nil {
		t.Errorf("a table without snapshots: %d", empty.SnapshotID())
	}
	f.addFiles(f.writeFile(0, 3, 0))
	first := pin()
	f.addFiles(f.writeFile(3, 2, 0))
	f.addFiles(f.writeFile(5, 1, 0))
	last := pin()
	if err := check(last, first.SnapshotID()); err != nil {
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
	if err := check(pin(), last.SnapshotID()); err == nil {
		t.Error("an increment over deleted rows is accepted")
	}
}
