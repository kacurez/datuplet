package authz

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// memberRelations are the project relations that each make a user a Datuplet
// member. describe_effective is not used: it also admits catalog-only grants.
var memberRelations = []string{RelationDataAdmin, RelationSelect, RelationSecurityAdmin}

// IsProjectMember reports whether user (a "user:..." string) is a member of the
// lakekeeper project. If any check fails it returns false and the error.
func IsProjectMember(ctx context.Context, a Authorizer, user, lakekeeperProjectID string) (bool, error) {
	queries := make([]CheckQuery, len(memberRelations))
	for i, rel := range memberRelations {
		queries[i] = CheckQuery{User: user, Relation: rel, Object: ProjectObject(lakekeeperProjectID)}
	}
	allowed, errs := a.BatchCheck(ctx, queries)
	if err := errors.Join(errs...); err != nil {
		return false, fmt.Errorf("check project membership: %w", err)
	}
	return slices.Contains(allowed, true), nil
}

// ListMemberProjects returns every project IsProjectMember holds for, each once.
func ListMemberProjects(ctx context.Context, a Authorizer, user string) ([]Object, error) {
	var out []Object
	for _, rel := range memberRelations {
		objs, err := a.ListObjects(ctx, user, rel, TypeProject)
		if err != nil {
			return nil, fmt.Errorf("list projects with %s: %w", rel, err)
		}
		for _, o := range objs {
			if !slices.Contains(out, o) {
				out = append(out, o)
			}
		}
	}
	return out, nil
}
