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
	tbl, plan, err := LoadOrCreateTable(ctx, cat, "ns", "tbl", idSchemaProvider(t), Layout{ClusterBy: []string{"id"}})
	if err != nil || plan.Mismatch != "" || !plan.Layout.DeclaresOrder || plan.Layout.DeclaresSpec || !plan.Layout.SortOrder.Equals(tbl.SortOrder()) {
		t.Fatalf("plan %+v, %v", plan, err)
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
		if d, err := layoutDiffers(staged.Table, Layout{ClusterBy: []string{"id"}}); d == "" || err != nil {
			t.Errorf("%s equals clusterBy [id] (%v)", order, err)
		}
	}
}

// existingTable creates ns.tbl with a renamed column 1, "id", a decimal column
// 2, "price", and a long column 3, "old_id".
func existingTable(t *testing.T, spec iceberg.PartitionSpec, orderBy ...int) catalog.Catalog {
	t.Helper()
	ctx := context.Background()
	cat, err := hadoop.NewCatalog("unit", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, catalog.ToIdentifier("ns"), nil); err != nil {
		t.Fatal(err)
	}
	order := icebergtable.UnsortedSortOrder
	if len(orderBy) > 0 {
		var fields []icebergtable.SortField
		for _, id := range orderBy {
			fields = append(fields, icebergtable.SortField{SourceIDs: []int{id}, Transform: iceberg.IdentityTransform{}, Direction: icebergtable.SortASC, NullOrder: icebergtable.NullsFirst})
		}
		if order, err = icebergtable.NewSortOrder(1, fields); err != nil {
			t.Fatal(err)
		}
	}
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "old_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "price", Type: iceberg.DecimalTypeOf(10, 2)},
		iceberg.NestedField{ID: 3, Name: "other", Type: iceberg.PrimitiveTypes.Int64})
	tbl, err := cat.CreateTable(ctx, catalog.ToIdentifier("ns", "tbl"), sc, catalog.WithPartitionSpec(&spec), catalog.WithSortOrder(order))
	if err != nil {
		t.Fatal(err)
	}
	for _, names := range [][2]string{{"old_id", "id"}, {"other", "old_id"}} {
		txn := tbl.NewTransaction()
		if err := txn.UpdateSchema(true, false).RenameColumn([]string{names[0]}, names[1]).Commit(); err != nil {
			t.Fatal(err)
		}
		if tbl, err = txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return cat
}

// A declared column the gateway cannot sort by fails, also when the table's
// order has it. Without clusterBy such a table is written unsorted.
func TestUnsupportedSortOrder(t *testing.T) {
	for _, orderBy := range [][]int{{2}, {1, 2}} {
		cat := existingTable(t, *iceberg.UnpartitionedSpec, orderBy...)
		columns := []string{"id", "price"}[2-len(orderBy):]
		for _, replace := range []bool{false, true} {
			_, _, err := LoadOrCreateTable(context.Background(), cat, "ns", "tbl", nil, Layout{ClusterBy: columns, Replace: replace})
			if !errors.Is(err, ErrInvalidClustering) || !strings.Contains(err.Error(), `cannot cluster by column "price" of type decimal(10, 2)`) {
				t.Errorf("clusterBy %v, replace %v: err = %v", columns, replace, err)
			}
			tbl, plan, err := LoadOrCreateTable(context.Background(), cat, "ns", "tbl", nil, Layout{Replace: replace})
			if err != nil || plan.Mismatch != "" || plan.Layout.DeclaresOrder {
				t.Fatalf("no clusterBy: plan %+v, %v", plan, err)
			}
			if by, id := ClusterColumns(tbl); by != nil || id != 0 {
				t.Errorf("no clusterBy: sorted by %v, order %d; want unsorted", by, id)
			}
		}
	}
}

// Layouts are compared by column id: names mean the current schema's columns,
// whatever they were called when the layout was made.
func TestLayoutOfRenamedColumns(t *testing.T) {
	bucket := func(n int) iceberg.PartitionSpec {
		return iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "old_id_bucket", Transform: iceberg.BucketTransform{NumBuckets: n}})
	}
	cat := existingTable(t, bucket(4), 1)
	for column, same := range map[string]bool{"id": true, "old_id": false} {
		for _, layout := range []Layout{{ClusterBy: []string{column}}, {PartitionBy: []PartitionField{{column, "bucket[4]"}}}} {
			_, plan, err := LoadOrCreateTable(context.Background(), cat, "ns", "tbl", nil, layout)
			if err != nil || (plan.Mismatch == "") != same || (plan.Layout != nil) != same {
				t.Errorf("%+v: plan %+v, %v; want a match: %v", layout, plan, err, same)
			}
		}
	}
	_, plan, err := LoadOrCreateTable(context.Background(), cat, "ns", "tbl", nil, Layout{PartitionBy: []PartitionField{{"id", "bucket[8]"}}})
	if err != nil || !strings.Contains(plan.Mismatch, "partitionBy [bucket[8](id)] differs from the existing table's partition spec [bucket[4](id)]") {
		t.Errorf("another bucket count: plan %+v, %v", plan, err)
	}
}
