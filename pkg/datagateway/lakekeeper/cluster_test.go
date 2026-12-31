package lakekeeper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestBuildSortOrder(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 3, Name: "price", Type: iceberg.DecimalTypeOf(10, 2)},
		iceberg.NestedField{ID: 4, Name: "payload", Type: iceberg.VariantType{}},
		iceberg.NestedField{ID: 5, Name: "s", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{{ID: 6, Name: "x", Type: iceberg.PrimitiveTypes.Int64}}}},
	)
	order, err := BuildSortOrder([]string{"ts", "id"}, sc)
	if err != nil {
		t.Fatal(err)
	}
	if want := "2 asc nulls-first"; order.Len() != 2 || !strings.Contains(order.String(), want) || order.Field(1).SourceID() != 1 {
		t.Errorf("order = %s", order)
	}
	if order, err := BuildSortOrder(nil, sc); err != nil || !order.IsUnsorted() {
		t.Errorf("no columns: %s, %v", order, err)
	}
	for column, want := range map[string]string{
		"nope":    `column "nope" is not in the table schema`,
		"s.x":     `column "s.x" is not in the table schema`,
		"price":   `cannot cluster by column "price" of type decimal(10, 2)`,
		"payload": `cannot cluster by column "payload" of type variant`,
		"s":       `cannot cluster by column "s"`,
	} {
		if _, err := BuildSortOrder([]string{"id", column}, sc); !errors.Is(err, ErrInvalidClustering) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", column, err, want)
		}
	}
}

// A table is created with the declared order; ClusterColumns reads it back and
// ignores an order that clusterBy cannot declare.
func TestTableSortOrder(t *testing.T) {
	ctx := context.Background()
	cat, err := hadoop.NewCatalog("unit", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tbl, diff, err := LoadOrCreateTable(ctx, cat, "ns", "tbl", idSchemaProvider(t), Layout{ClusterBy: []string{"id"}})
	if err != nil || diff != (LayoutDiff{}) {
		t.Fatalf("diff %+v, %v", diff, err)
	}
	if columns, id := ClusterColumns(tbl); !slices.Equal(columns, []string{"id"}) || id == 0 || id != tbl.Metadata().DefaultSortOrder() {
		t.Fatalf("ClusterColumns = %v, %d", columns, id)
	}
	if _, _, err := LoadOrCreateTable(ctx, cat, "ns", "bad", idSchemaProvider(t), Layout{ClusterBy: []string{"nope"}}); !errors.Is(err, ErrInvalidClustering) {
		t.Fatalf("err = %v", err)
	}
	if _, err := cat.LoadTable(ctx, catalog.ToIdentifier("ns", "bad")); !errors.Is(err, catalog.ErrNoSuchTable) {
		t.Fatalf("table exists after a rejected clusterBy (LoadTable err %v)", err)
	}

	for _, f := range []icebergtable.SortField{
		{Transform: iceberg.IdentityTransform{}, Direction: icebergtable.SortDESC, NullOrder: icebergtable.NullsFirst},
		{Transform: iceberg.IdentityTransform{}, Direction: icebergtable.SortASC, NullOrder: icebergtable.NullsLast},
		{Transform: iceberg.BucketTransform{NumBuckets: 4}, Direction: icebergtable.SortASC, NullOrder: icebergtable.NullsFirst},
	} {
		f.SourceIDs = []int{1}
		order, err := icebergtable.NewSortOrder(1, []icebergtable.SortField{f})
		if err != nil {
			t.Fatal(err)
		}
		txn := tbl.NewTransaction()
		if err := txn.ReplaceSortOrder(order); err != nil {
			t.Fatal(err)
		}
		staged, err := txn.StagedTable()
		if err != nil {
			t.Fatal(err)
		}
		if columns, id := ClusterColumns(staged.Table); columns != nil || id != 0 {
			t.Errorf("%s: ClusterColumns = %v, %d", order, columns, id)
		}
		if layoutDiffers(staged.Table, Layout{ClusterBy: []string{"id"}}) == "" {
			t.Errorf("%s equals clusterBy [id]", order)
		}
	}
}
