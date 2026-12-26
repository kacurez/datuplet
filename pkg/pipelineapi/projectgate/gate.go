// Package projectgate centralizes the per-request prologue shared by the
// storage handlers and the query proxy: pid parse → lakekeeper-project-ID
// map → FGA project membership → warehouse resolution, with one bounded
// error taxonomy (bad_request / forbidden / unavailable / internal).
package projectgate

import (
	"context"
	"errors"
	"net/http"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
)

// Gate owns the project-scoped request prologue shared by the storage
// handlers and the query proxy: pid parse → lakekeeper-project-ID map →
// FGA project membership → warehouse resolution, with ONE error taxonomy.
type Gate struct {
	LakekeeperProjectIDFor func(ctx context.Context, datupletProjectID uuid.UUID) (string, error)
	Authorizer             authz.Authorizer
	// WarehouseFor returns the warehouse, with its BARE name, for a lakekeeper project.
	WarehouseFor func(ctx context.Context, lakekeeperProjectID string) (lakekeeper.Warehouse, error)
}

// Error carries the HTTP mapping for a failed gate step. Kind doubles as
// the audit/metric outcome label; the set is bounded:
// bad_request / forbidden / unavailable / internal.
type Error struct {
	Status int
	Kind   string
	Msg    string
}

// Message strings deliberately preserve the storage handlers' current
// wording so the existing handler tests keep passing after the Task 0.2
// refactor.

// Authorize validates pid, maps it to the lakekeeper project ID, and
// enforces project membership for userID — the read-path bar shared by
// every storage handler and the query proxy.
func (g *Gate) Authorize(ctx context.Context, userID, pid string) (uuid.UUID, string, *Error) {
	return g.authorize(ctx, pid, func(lkPID string) (bool, error) {
		return authz.IsProjectMember(ctx, g.Authorizer, authz.UserObject(userID).String(), lkPID)
	})
}

// AuthorizeRelation is Authorize with an explicit FGA relation, for routes
// that need a higher bar than membership. Destructive storage operations use
// "data_admin" — the same relation gating pipeline PUT and run triggers,
// which a project viewer (`select`) does not hold.
func (g *Gate) AuthorizeRelation(ctx context.Context, userID, pid, relation string) (uuid.UUID, string, *Error) {
	return g.authorize(ctx, pid, func(lkPID string) (bool, error) {
		return g.Authorizer.Check(ctx, authz.UserObject(userID).String(), relation, authz.ProjectObject(lkPID))
	})
}

func (g *Gate) authorize(ctx context.Context, pid string, check func(lkPID string) (bool, error)) (uuid.UUID, string, *Error) {
	parsed, err := uuid.Parse(pid)
	if err != nil {
		return uuid.Nil, "", &Error{Status: http.StatusBadRequest, Kind: "bad_request", Msg: "invalid project id"}
	}
	// Nil deps = authz-disabled / partially-wired deployment. Soft-degrade
	// with 503 — never panic (main.go leaves authzr nil when
	// OPENFGA_MODEL_VERSION is unset).
	if g.LakekeeperProjectIDFor == nil || g.Authorizer == nil {
		return uuid.Nil, "", &Error{Status: http.StatusServiceUnavailable, Kind: "unavailable", Msg: "project authz not yet provisioned"}
	}
	lkPID, err := g.LakekeeperProjectIDFor(ctx, parsed)
	if err != nil || lkPID == "" {
		return uuid.Nil, "", &Error{Status: http.StatusServiceUnavailable, Kind: "unavailable", Msg: "project authz not yet provisioned"}
	}
	allowed, err := check(lkPID)
	if err != nil {
		if errors.Is(err, authz.ErrAuthzUnavailable) {
			return uuid.Nil, "", &Error{Status: http.StatusServiceUnavailable, Kind: "unavailable", Msg: "authz backend unavailable"}
		}
		return uuid.Nil, "", &Error{Status: http.StatusInternalServerError, Kind: "internal", Msg: "check authz"}
	}
	if !allowed {
		return uuid.Nil, "", &Error{Status: http.StatusForbidden, Kind: "forbidden", Msg: "forbidden"}
	}
	return parsed, lkPID, nil
}

// Warehouse resolves the warehouse for an authorized lkPID.
func (g *Gate) Warehouse(ctx context.Context, lakekeeperProjectID string) (lakekeeper.Warehouse, *Error) {
	var none lakekeeper.Warehouse
	if g.WarehouseFor == nil {
		return none, &Error{Status: http.StatusServiceUnavailable, Kind: "unavailable", Msg: "no warehouse resolver configured"}
	}
	wh, err := g.WarehouseFor(ctx, lakekeeperProjectID)
	if err != nil || wh.Name == "" {
		return none, &Error{Status: http.StatusServiceUnavailable, Kind: "unavailable", Msg: "no warehouse registered for project"}
	}
	return wh, nil
}

// QualifiedWarehouse = Authorize + Warehouse + "lkPID/name" composition
// (plain concatenation — never path.Join). The query proxy's one-call path.
func (g *Gate) QualifiedWarehouse(ctx context.Context, userID, pid string) (string, *Error) {
	_, lkPID, gerr := g.Authorize(ctx, userID, pid)
	if gerr != nil {
		return "", gerr
	}
	wh, gerr := g.Warehouse(ctx, lkPID)
	if gerr != nil {
		return "", gerr
	}
	return lkPID + "/" + wh.Name, nil
}
