//go:build integration

package authz

import (
	"context"
	"slices"
	"testing"
)

// One project p with warehouses w (namespace n, table t) and w2, in the
// hierarchy tuples lakekeeper writes.
const (
	matrixProject = "project:p"
	matrixWh      = "warehouse:w"
	matrixOtherWh = "warehouse:w2"
	matrixNs      = "namespace:n"
	matrixTable   = "lakekeeper_table:w/t"
)

func matrixAuthorizer(t *testing.T) *OpenFGAAuthorizer {
	t.Helper()
	fga := startUpstreamFGA(t)
	a := newTestAuthorizer(t, fga.URL, fga.StoreID, fga.ModelID)
	var tuples []Tuple
	for _, h := range [][3]string{
		{matrixProject, "project", matrixWh},
		{matrixWh, "warehouse", matrixProject},
		{matrixProject, "project", matrixOtherWh},
		{matrixOtherWh, "warehouse", matrixProject},
		{matrixWh, "parent", matrixNs},
		{matrixNs, "namespace", matrixWh},
		{matrixNs, "parent", matrixTable},
		{matrixTable, "child", matrixNs},
	} {
		tuples = append(tuples, Tuple{User: h[0], Relation: h[1], Object: mustObject(t, h[2])})
	}
	if err := a.WriteTuples(context.Background(), tuples); err != nil {
		t.Fatalf("write hierarchy: %v", err)
	}
	return a
}

func mustObject(t *testing.T, s string) Object {
	t.Helper()
	o, err := ParseObject(s)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestUpstreamModel_AccessMatrix(t *testing.T) {
	a := matrixAuthorizer(t)
	ctx := context.Background()

	onProject := func(relation string) []Tuple { return []Tuple{{Relation: relation, Object: ProjectObject("p")}} }
	onWarehouse := func(relations ...string) []Tuple { return WarehouseTuples("", "w", relations...) }
	projectRelations := []string{"data_admin", "describe_effective", "can_grant_data_admin"}
	// The privileges lakekeeper's actions read on a warehouse.
	warehouseRelations := []string{"create_effective", "write_effective", "select_effective", "modify_effective"}
	tableRelations := []string{"can_get_metadata", "can_read_data", "can_write_data", "can_commit", "can_drop"}
	readTable, writeTable := tableRelations[:2], tableRelations[:4]

	for _, tc := range []struct {
		name           string
		grants         []Tuple
		member         bool
		project        []string
		warehouse      []string
		otherWarehouse []string
		table          []string
	}{
		{"admin", onProject(RelationProjectAdmin), true, projectRelations, warehouseRelations, warehouseRelations, tableRelations},
		{"editor", onProject(RelationDataAdmin), true, []string{"data_admin", "describe_effective"}, warehouseRelations, warehouseRelations, tableRelations},
		{"viewer", onProject(RelationSelect), true, []string{"describe_effective"}, []string{"select_effective"}, []string{"select_effective"}, readTable},
		{"app", onProject(RelationSelect), true, []string{"describe_effective"}, []string{"select_effective"}, []string{"select_effective"}, readTable},
		{"security-admin", onProject(RelationSecurityAdmin), true, []string{"describe_effective", "can_grant_data_admin"}, nil, nil, []string{"can_get_metadata"}},
		{"run", onWarehouse(RelationCreate, RelationWrite), false, nil, []string{"create_effective", "write_effective", "select_effective"}, nil, writeTable},
		{"read-only-run", onWarehouse(RelationSelect), false, nil, []string{"select_effective"}, nil, readTable},
		// Catalog-only grants on the project do not make a member.
		{"describe-only", onProject("describe"), false, []string{"describe_effective"}, nil, nil, []string{"can_get_metadata"}},
		{"create-only", onProject(RelationCreate), false, nil, []string{"create_effective"}, []string{"create_effective"}, nil},
		{"write-only", onProject(RelationWrite), false, []string{"describe_effective"}, []string{"write_effective", "select_effective"}, []string{"write_effective", "select_effective"}, writeTable},
		{"modify-only", onProject(RelationModify), false, []string{"describe_effective"}, []string{"write_effective", "select_effective", "modify_effective"}, []string{"write_effective", "select_effective", "modify_effective"}, tableRelations},
		{"nobody", nil, false, nil, nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			user := UserObject(tc.name).String()
			for i := range tc.grants {
				tc.grants[i].User = user
			}
			if err := a.WriteTuples(ctx, tc.grants); err != nil {
				t.Fatalf("WriteTuples: %v", err)
			}

			if got, err := IsProjectMember(ctx, a, user, "p"); err != nil || got != tc.member {
				t.Errorf("member = %v, %v; want %v", got, err, tc.member)
			}
			objs, err := ListMemberProjects(ctx, a, user)
			if err != nil || slices.Contains(objs, ProjectObject("p")) != tc.member {
				t.Errorf("member projects = %v, %v; want member %v", objs, err, tc.member)
			}
			check := func(obj string, relations, want []string) {
				t.Helper()
				for _, rel := range relations {
					got, err := a.Check(ctx, user, rel, mustObject(t, obj))
					if err != nil {
						t.Fatalf("Check %s on %s: %v", rel, obj, err)
					}
					if got != slices.Contains(want, rel) {
						t.Errorf("%s on %s = %v", rel, obj, got)
					}
				}
			}
			check(matrixProject, projectRelations, tc.project)
			check(matrixWh, warehouseRelations, tc.warehouse)
			check(matrixOtherWh, warehouseRelations, tc.otherWarehouse)
			check(matrixTable, tableRelations, tc.table)
			for _, g := range tc.grants {
				check(g.Object.String(), []string{g.Relation}, []string{g.Relation})
				if g.Object.Type() == TypeWarehouse {
					check(matrixOtherWh, []string{g.Relation}, nil)
				}
			}
		})
	}
}

// The preview sweeper opens the catalog, lists a namespace's tables, purges
// them and drops the namespace. These are the actions lakekeeper checks for it.
func TestUpstreamModel_SweeperGrant(t *testing.T) {
	a := matrixAuthorizer(t)
	ctx := context.Background()
	actions := [][2]string{
		{matrixWh, "can_get_config"},
		{matrixNs, "can_get_metadata"},
		{matrixNs, "can_list_tables"},
		{matrixTable, "can_include_in_list"},
		{matrixTable, "can_drop"},
		{matrixNs, "can_delete"},
	}
	check := func(subject string, want bool) {
		t.Helper()
		for _, act := range actions {
			got, err := a.Check(ctx, UserObject(subject).String(), act[1], mustObject(t, act[0]))
			if err != nil {
				t.Fatalf("Check %v: %v", act, err)
			}
			if got != want {
				t.Errorf("%s: %s on %s = %v, want %v", subject, act[1], act[0], got, want)
			}
		}
	}

	grant := WarehouseTuples("preview-sweeper-1", "w", RelationModify)
	check("preview-sweeper-1", false)
	if err := a.WriteTuples(ctx, grant); err != nil {
		t.Fatal(err)
	}
	check("preview-sweeper-1", true)
	if err := a.DeleteTuples(ctx, grant); err != nil {
		t.Fatal(err)
	}
	check("preview-sweeper-1", false)

	if err := a.WriteTuples(ctx, WarehouseTuples("other-sweeper", "w2", RelationModify)); err != nil {
		t.Fatal(err)
	}
	check("other-sweeper", false)
	if err := a.WriteTuples(ctx, WarehouseTuples("run", "w", RelationCreate, RelationWrite)); err != nil {
		t.Fatal(err)
	}
	for _, act := range [][2]string{{matrixTable, "can_drop"}, {matrixNs, "can_delete"}} {
		if got, err := a.Check(ctx, UserObject("run").String(), act[1], mustObject(t, act[0])); err != nil || got {
			t.Errorf("run: %s on %s = %v, %v; want denied", act[1], act[0], got, err)
		}
	}
}
