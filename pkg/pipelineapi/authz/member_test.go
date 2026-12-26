package authz_test

import (
	"context"
	"errors"
	"testing"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
)

type failingRelation struct {
	*authztest.Fake
	relation string
}

func (f failingRelation) BatchCheck(ctx context.Context, queries []authz.CheckQuery) ([]bool, []error) {
	allowed, errs := f.Fake.BatchCheck(ctx, queries)
	for i, q := range queries {
		if q.Relation == f.relation {
			allowed[i], errs[i] = false, authz.ErrAuthzUnavailable
		}
	}
	return allowed, errs
}

func TestIsProjectMember(t *testing.T) {
	ctx := context.Background()
	const user = "user:oidc~a"
	for relation, want := range map[string]bool{
		"data_admin": true, "select": true, "security_admin": true,
		"describe": false, "describe_effective": false, "create": false, "write": false, "modify": false,
	} {
		f := authztest.New()
		f.Allow(user, relation, authz.ProjectObject("p"))
		if got, err := authz.IsProjectMember(ctx, f, user, "p"); err != nil || got != want {
			t.Errorf("%s: member = %v, %v; want %v", relation, got, err, want)
		}
		if got, _ := authz.IsProjectMember(ctx, f, user, "other"); got {
			t.Errorf("%s: member of another project", relation)
		}
	}
}

func TestIsProjectMember_AnyCheckErrorFailsClosed(t *testing.T) {
	f := authztest.New()
	f.Allow("user:oidc~a", "select", authz.ProjectObject("p"))
	got, err := authz.IsProjectMember(context.Background(), failingRelation{f, "security_admin"}, "user:oidc~a", "p")
	if got || !errors.Is(err, authz.ErrAuthzUnavailable) {
		t.Errorf("member = %v, %v; want false, ErrAuthzUnavailable", got, err)
	}
}

func TestListMemberProjects_UnionWithoutDuplicates(t *testing.T) {
	const user = "user:oidc~a"
	f := authztest.New()
	f.Allow(user, "data_admin", authz.ProjectObject("p1"))
	f.Allow(user, "select", authz.ProjectObject("p1"))
	f.Allow(user, "select", authz.ProjectObject("p2"))
	f.Allow(user, "security_admin", authz.ProjectObject("p3"))
	f.Allow(user, "describe_effective", authz.ProjectObject("p4"))
	objs, err := authz.ListMemberProjects(context.Background(), f, user)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, o := range objs {
		got[o.ID()]++
	}
	if len(objs) != 3 || got["p1"] != 1 || got["p2"] != 1 || got["p3"] != 1 {
		t.Errorf("projects = %v, want p1, p2 and p3 once each", objs)
	}
}
