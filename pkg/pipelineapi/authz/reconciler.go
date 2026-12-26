package authz

import (
	"context"
	"errors"
	"fmt"
)

// WriteAdminTuple writes the canonical "user is project_admin on lakekeeper
// Project" tuple.
//
// `userSubject` is the bare OIDC sub (e.g. UUID for cluster mode,
// localmode.UserID for local mode); the `oidc~` prefix is applied by
// UserObject. `lakekeeperProjectID` is the UUID lakekeeper allocated at
// POST /management/v1/project time and that's stored in
// projects.lakekeeper_project_id.
//
// `project_admin` is the lock-out-protected lakekeeper builtin. Using
// bare "admin" or "data_admin" would NOT give the user lakekeeper-side
// write access to the project; `project_admin` is the strongest grant
// for the project creator.
func WriteAdminTuple(ctx context.Context, a Authorizer, userSubject, lakekeeperProjectID string) error {
	if userSubject == "" {
		return errors.New("WriteAdminTuple: userSubject is required")
	}
	if lakekeeperProjectID == "" {
		return errors.New("WriteAdminTuple: lakekeeperProjectID is required")
	}
	return WriteProjectTuple(ctx, a, userSubject, "project_admin", lakekeeperProjectID)
}

// WriteProjectTuple writes ONE `<userSubject> <relation> project:<id>` tuple.
//
// `userSubject` is the BARE subject (a user UUID, or RFC 028's "app-<uuid>") —
// UserObject applies the `oidc~`/`user:` composition, so callers must never
// pre-compose it (that yields user:oidc~user:oidc~… and matches nothing).
func WriteProjectTuple(ctx context.Context, a Authorizer, userSubject, relation, lakekeeperProjectID string) error {
	if userSubject == "" {
		return errors.New("WriteProjectTuple: userSubject is required")
	}
	if relation == "" {
		return errors.New("WriteProjectTuple: relation is required")
	}
	if lakekeeperProjectID == "" {
		return errors.New("WriteProjectTuple: lakekeeperProjectID is required")
	}
	tuple := Tuple{
		User:     UserObject(userSubject).String(),
		Relation: relation,
		Object:   ProjectObject(lakekeeperProjectID),
	}
	if err := a.WriteTuples(ctx, []Tuple{tuple}); err != nil {
		return fmt.Errorf("write %s tuple: %w", relation, err)
	}
	return nil
}

// WarehouseTuples returns one `<userSubject> <relation> warehouse:<id>` tuple
// per relation. userSubject is bare, as for WriteProjectTuple.
func WarehouseTuples(userSubject, warehouseID string, relations ...string) []Tuple {
	out := make([]Tuple, len(relations))
	for i, rel := range relations {
		out[i] = Tuple{User: UserObject(userSubject).String(), Relation: rel, Object: WarehouseObject(warehouseID)}
	}
	return out
}

// DeleteProjectTuple removes ONE `<userSubject> <relation> project:<id>`
// tuple. The counterpart of WriteProjectTuple, and the single-relation
// form of DeleteProjectTuples.
//
// RFC 028's app identity uses this directly: an app only ever holds `select`,
// so looping every relation would issue two guaranteed-miss round-trips per
// app delete.
func DeleteProjectTuple(ctx context.Context, a Authorizer, userSubject, relation, lakekeeperProjectID string) error {
	if userSubject == "" {
		return errors.New("DeleteProjectTuple: userSubject is required")
	}
	if relation == "" {
		return errors.New("DeleteProjectTuple: relation is required")
	}
	if lakekeeperProjectID == "" {
		return errors.New("DeleteProjectTuple: lakekeeperProjectID is required")
	}
	t := Tuple{
		User:     UserObject(userSubject).String(),
		Relation: relation,
		Object:   ProjectObject(lakekeeperProjectID),
	}
	if err := a.DeleteTuples(ctx, []Tuple{t}); err != nil {
		return fmt.Errorf("delete %s tuple for user %q: %w", relation, userSubject, err)
	}
	return nil
}

// DeleteProjectTuples removes every relation tuple whose object is the
// given lakekeeper Project, for the given user(s).
//
// We don't have a reliable cross-user enumeration via the Authorizer
// interface (ListObjects is user→object, not object→user), so callers
// pass the known users explicitly. The admin delete-project flow today
// only knows the creator — that's the user we wrote the project_admin
// tuple for; deleting that one tuple is sufficient.
func DeleteProjectTuples(ctx context.Context, a Authorizer, lakekeeperProjectID string, userSubjects []string) error {
	if lakekeeperProjectID == "" {
		return errors.New("DeleteProjectTuples: lakekeeperProjectID is required")
	}
	if len(userSubjects) == 0 {
		return nil
	}
	for _, sub := range userSubjects {
		// Every relation `admin grant` can write.
		for _, rel := range []string{RelationProjectAdmin, RelationDataAdmin, RelationSelect} {
			if err := DeleteProjectTuple(ctx, a, sub, rel, lakekeeperProjectID); err != nil {
				return err
			}
		}
	}
	return nil
}

// EnsureUserHasProjectAdmin verifies via FGA Check that userSubject has
// `project_admin` on lakekeeperProjectID. Returns (true, nil) if the
// tuple is present, (false, nil) if it's missing, or (_, err) on
// backend errors.
//
// Used by EnsureProjectAuthz to detect the "lakekeeper Project exists
// + projects.lakekeeper_project_id set + FGA tuple lost" recovery case.
func EnsureUserHasProjectAdmin(ctx context.Context, a Authorizer, userSubject, lakekeeperProjectID string) (bool, error) {
	if userSubject == "" || lakekeeperProjectID == "" {
		return false, errors.New("EnsureUserHasProjectAdmin: both userSubject and lakekeeperProjectID required")
	}
	allowed, err := a.Check(ctx, UserObject(userSubject).String(), "project_admin", ProjectObject(lakekeeperProjectID))
	if err != nil {
		return false, fmt.Errorf("check project_admin: %w", err)
	}
	return allowed, nil
}
