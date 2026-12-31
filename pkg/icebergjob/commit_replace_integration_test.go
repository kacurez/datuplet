//go:build integration

package icebergjob

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIntegrationFullLoadReplacesEverything(t *testing.T) {
	for _, partitioned := range []bool{false, true} {
		name := map[bool]string{false: "replace_unpart", true: "replace_part"}[partitioned]
		t.Run(name, func(t *testing.T) {
			e := newCmpEnv(t, name, partitioned, iceberg.Properties{
				icebergtable.PropertyFormatVersion: "3",
				icebergtable.WriteDeleteModeKey:    icebergtable.WriteModeMergeOnRead,
			})
			checkReplace(t, e.cat, e.ident, partitioned, e.writeFile)
		})
	}
}

func TestIntegrationReplacePartitions(t *testing.T) {
	for version, retries := range map[string]string{"2": "4", "3": "0"} {
		t.Run("v"+version, func(t *testing.T) {
			e := newCmpEnv(t, "replace_partitions_v"+version, true, iceberg.Properties{
				icebergtable.PropertyFormatVersion: version,
				icebergtable.CommitNumRetriesKey:   retries,
				icebergtable.WriteDeleteModeKey:    icebergtable.WriteModeMergeOnRead,
			})
			checkReplacePartitions(t, e.cat, e.ident, e.writeFile, func(race func()) catalog.Catalog {
				return &hookCatalog{Catalog: e.cat, commit: func(n int, next func() (icebergtable.Metadata, string, error)) (icebergtable.Metadata, string, error) {
					if n == 1 {
						race()
					}
					return next()
				}}
			})
		})
	}
}

// Lakekeeper takes the spec change and the replaced files in one commit.
func TestIntegrationLayoutChange(t *testing.T) {
	for name, check := range map[string]func(*testing.T, catalog.Catalog, icebergtable.Identifier, func(string, []int64, string) string){
		"chain": checkLayoutChange, "race": checkLayoutRace, "order": checkSortOrderChange,
	} {
		t.Run(name, func(t *testing.T) {
			e := newCmpEnv(t, "layout_"+name, false, iceberg.Properties{icebergtable.PropertyFormatVersion: "3"})
			check(t, e.cat, e.ident, e.writeFile)
		})
	}
}

// Lakekeeper refuses a commit when only the table's default spec or sort order
// changed since the attempt read it, and the next attempt restores the declared
// layout.
func TestIntegrationLayoutRequirements(t *testing.T) {
	e := newCmpEnv(t, "layout_requirements", false, iceberg.Properties{icebergtable.PropertyFormatVersion: "3"})
	ours := &Layout{PartitionSpec: iceberg.NewPartitionSpec(layoutByName), DeclaresSpec: true, SortOrder: sortedBy(t, 1), DeclaresOrder: true}
	evolve(t, e.cat, e.ident, ours)
	for name, theirs := range map[string]*Layout{
		"spec":  {PartitionSpec: iceberg.NewPartitionSpec(layoutByTens), DeclaresSpec: true},
		"order": {SortOrder: sortedBy(t, 2), DeclaresOrder: true},
	} {
		tbl := mustLoad(t, e.cat, e.ident)
		spec := tbl.Spec()
		part := &PartitionedFiles{Tuples: []map[int]any{{spec.Field(0).FieldID: "a"}}, SortOrderIDs: []int{tbl.SortOrder().OrderID()},
			Layout: &Layout{PartitionSpec: spec, SortOrder: tbl.SortOrder(), DeclaresSpec: true, DeclaresOrder: true}}
		cat := &hookCatalog{Catalog: e.cat, commit: func(n int, next func() (icebergtable.Metadata, string, error)) (icebergtable.Metadata, string, error) {
			if n == 1 {
				evolve(t, e.cat, e.ident, theirs)
			}
			return next()
		}}
		if _, err := CommitTableFiles(context.Background(), cat, e.ident, []string{e.writeFile(name+".parquet", []int64{1}, "a")}, part, WriteModeFullLoad, nil, name); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if err := ours.check(mustLoad(t, e.cat, e.ident)); err != nil || cat.commits != 2 {
			t.Errorf("%s: %v after %d commits, want the declared layout after 2", name, err, cat.commits)
		}
	}
}

// Lakekeeper takes the snapshot that an empty replace of an empty table leaves
// for its commit key, alone and with a layout change.
func TestIntegrationEmptyReplaceLeavesItsKey(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			e := newCmpEnv(t, "marker_v"+version, false, iceberg.Properties{icebergtable.PropertyFormatVersion: version})
			checkMarkerAppending(t, e.cat, e.ident, e.writeFile)
		})
	}
}

// Lakekeeper refuses a commit when only the table's schema changed since the
// attempt read it.
func TestIntegrationCommitForAnotherSchema(t *testing.T) {
	e := newCmpEnv(t, "other_schema", false, iceberg.Properties{icebergtable.PropertyFormatVersion: "3"})
	checkSchemaCondition(t, e.cat, e.ident, e.writeFile)
}

// A namespace dropped with its table is told from one that is hidden.
func TestIntegrationDroppedNamespace(t *testing.T) {
	ctx := context.Background()
	cat := lkCatalog(t, sharedLakekeeper(t))
	ident := icebergtable.Identifier{"dropped_ns", "t"}
	if err := cat.CreateNamespace(ctx, ident[:1], nil); err != nil {
		t.Fatal(err)
	}
	tbl, err := cat.CreateTable(ctx, ident, partIceSchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.DropTable(ctx, ident); err != nil {
		t.Fatal(err)
	}
	if err := cat.DropNamespace(ctx, ident[:1]); err != nil {
		t.Fatal(err)
	}
	_, err = CommitTableFiles(ctx, PinTable(cat, tbl.Metadata().TableUUID()), ident, nil, nil, WriteModeFullLoad, nil, "k")
	if !IsNotApplicable(err) || !strings.Contains(err.Error(), "dropped with its namespace") {
		t.Errorf("err = %v", err)
	}
}
