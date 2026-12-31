package icebergjob

import (
	"testing"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"
)

func TestSplitByDeletes(t *testing.T) {
	file := func(content iceberg.ManifestEntryContent, path string, n int64) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content, path, iceberg.ParquetFile, nil, nil, nil, n, 10)
		if err != nil {
			t.Fatal(err)
		}
		return b.Build()
	}
	d1, d2, d3 := file(iceberg.EntryContentEqDeletes, "d1", 10), file(iceberg.EntryContentEqDeletes, "d2", 10), file(iceberg.EntryContentEqDeletes, "d3", 10)
	task := func(deletes ...iceberg.DataFile) icebergtable.FileScanTask {
		return icebergtable.FileScanTask{File: file(iceberg.EntryContentData, "f", 1), EqualityDeleteFiles: deletes}
	}
	group := compaction.Group{PartitionKey: "p", Tasks: []icebergtable.FileScanTask{
		task(d1, d2, d3), // 30 and their combination, 30
		task(d3, d2, d1), // nothing more
		task(d2, d3),     // a combination of 20
		task(d3),         // nothing more
		task(),
	}}
	for _, tc := range []struct {
		max  int64
		want []int
	}{
		{80, []int{5}},
		{79, []int{2, 3}},
		{1, []int{2, 3}}, // over the limit already, but the second file adds nothing
	} {
		var got []int
		for _, g := range splitByDeletes([]compaction.Group{group}, tc.max) {
			got = append(got, len(g.Tasks))
			if g.PartitionKey != "p" || g.TotalSizeBytes != int64(10*len(g.Tasks)) {
				t.Errorf("group %+v", g)
			}
		}
		if len(got) != len(tc.want) {
			t.Errorf("at most %d keys: groups of %v files, want %v", tc.max, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("at most %d keys: groups of %v files, want %v", tc.max, got, tc.want)
				break
			}
		}
	}
}
