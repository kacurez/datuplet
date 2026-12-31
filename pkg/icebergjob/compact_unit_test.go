package icebergjob

import (
	"errors"
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
)

func TestCompactOperationKey(t *testing.T) {
	k := CompactOperationKey("run", "comp", "raw", "events")
	if len(k) != 64 || k != CompactOperationKey("run", "comp", "raw", "events") {
		t.Fatalf("key %q not a stable sha256 hex", k)
	}
	for _, other := range []string{
		CompactOperationKey("run", "comp-b", "raw", "events"),
		CompactOperationKey("run", "comp", "raw", "events2"),
		CompactOperationKey("run", "compr", "aw", "events"),
	} {
		if other == k {
			t.Fatalf("distinct inputs share key %q", k)
		}
	}
}

func TestPlannedChanged(t *testing.T) {
	const base = 5
	spec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "name", Transform: iceberg.IdentityTransform{}})
	other := iceberg.NewPartitionSpecID(2, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "id", Transform: iceberg.IdentityTransform{}})
	specs := []iceberg.PartitionSpec{*iceberg.UnpartitionedSpec, spec, other}
	file := func(spec iceberg.PartitionSpec, content iceberg.ManifestEntryContent, path string, tuple map[int]any, ref string) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(spec, content, path, iceberg.ParquetFile, tuple, nil, nil, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if ref != "" {
			b.ReferencedDataFile(ref)
		}
		return b.Build()
	}
	const isData, pos, eq = iceberg.EntryContentData, iceberg.EntryContentPosDeletes, iceberg.EntryContentEqDeletes
	in := func(name any) map[int]any { return map[int]any{1000: name} }
	entry := func(seq int64, df iceberg.DataFile) iceberg.ManifestEntry {
		snap := int64(1)
		b := iceberg.NewManifestEntryBuilder(iceberg.EntryStatusEXISTING, &snap, df).SequenceNum(seq)
		if seq > 0 {
			b.FileSequenceNum(seq)
		}
		return b.Build()
	}
	a1, a2, b1 := file(spec, isData, "a1", in("a"), ""), file(spec, isData, "a2", in("a"), ""), file(spec, isData, "b1", in("b"), "")
	sized, err := iceberg.NewDataFileBuilder(spec, isData, "a1", iceberg.ParquetFile, in("a"), nil, nil, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	resized := sized.Build()
	scoped, err := iceberg.NewDataFileBuilder(spec, pos, "d", iceberg.ParquetFile, in("b"), nil, nil, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	bound := map[int][]byte{deleteFilePathID: []byte("a2")}
	bounded := scoped.LowerBoundValues(bound).UpperBoundValues(bound).Build()
	planned := []iceberg.ManifestEntry{entry(1, a1), entry(2, a2)}
	live := []iceberg.ManifestEntry{entry(1, a1), entry(2, a2), entry(3, b1)}

	for _, c := range []struct {
		name    string
		entries []iceberg.ManifestEntry
		want    bool
	}{
		{"nothing changed", live, true},
		{"append", append(live[:3:3], entry(6, file(spec, isData, "a3", in("a"), ""))), true},
		{"unplanned file gone", live[:2], true},
		{"planned file gone", live[1:], false},
		{"table emptied", nil, false},
		{"planned file added again", append(live[1:3:3], entry(6, a1)), false},
		{"another size at the path", append(live[1:3:3], entry(1, resized)), false},
		{"old delete in the partition", append(live[:3:3], entry(base, file(spec, eq, "d", in("a"), ""))), true},
		{"new delete in the partition", append(live[:3:3], entry(base+1, file(spec, eq, "d", in("a"), ""))), false},
		{"new position delete in the partition", append(live[:3:3], entry(base+1, file(spec, pos, "d", in("a"), ""))), false},
		{"new delete in another partition", append(live[:3:3], entry(base+1, file(spec, eq, "d", in("b"), ""))), true},
		{"new delete in the null partition", append(live[:3:3], entry(base+1, file(spec, eq, "d", in(nil), ""))), true},
		{"new global delete", append(live[:3:3], entry(base+1, file(*iceberg.UnpartitionedSpec, eq, "d", nil, ""))), false},
		{"new delete under another spec", append(live[:3:3], entry(base+1, file(other, eq, "d", map[int]any{1001: int64(1)}, ""))), true},
		{"new delete of a planned file", append(live[:3:3], entry(base+1, file(spec, pos, "d", in("a"), "a2"))), false},
		{"new delete of another file", append(live[:3:3], entry(base+1, file(spec, pos, "d", in("a"), "a3"))), true},
		{"new delete of a planned file, tagged with another partition", append(live[:3:3], entry(base+1, bounded)), false},
		{"delete without a sequence number", append(live[:3:3], entry(-1, file(spec, eq, "d", in("a"), ""))), false},
	} {
		if got, err := plannedChanged(c.entries, planned, base, specs); err != nil || (got == "") != c.want {
			t.Errorf("%s: %q, %v; want still valid = %v", c.name, got, err, c.want)
		}
	}

	unknown := append(live[:3:3], entry(base+1, file(iceberg.NewPartitionSpecID(9, spec.Field(0)), eq, "d", in("b"), "")))
	if got, err := plannedChanged(unknown, planned, base, specs); err == nil {
		t.Errorf("delete of an unknown spec: %q, %v; want an error", got, err)
	}
}

func TestCompactClassifyUnsupported(t *testing.T) {
	orc := fmt.Errorf("read data file: %w", fmt.Errorf("orc: %w", iceberg.ErrNotImplemented))
	got := classifyUnsupported(orc)
	if !errors.Is(got, ErrUnsupportedFile) || !errors.Is(got, iceberg.ErrNotImplemented) {
		t.Fatalf("classifyUnsupported(%v) = %v, want ErrUnsupportedFile wrapping ErrNotImplemented", orc, got)
	}
	other := errors.New("boom")
	if got := classifyUnsupported(other); errors.Is(got, ErrUnsupportedFile) {
		t.Fatalf("classifyUnsupported(%v) = %v, want unchanged", other, got)
	}
}
