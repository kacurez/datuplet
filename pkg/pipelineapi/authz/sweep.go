package authz

import (
	"context"
	"fmt"
	"slices"
	"time"

	openfga "github.com/openfga/go-sdk"
	"github.com/openfga/go-sdk/client"
)

const (
	// FinalSweepGrace is how long after the first clean sweep of an identity
	// the final one may run. Lakekeeper authorizes a create before it writes
	// the ownership tuple, so a clean sweep is not final on its own.
	FinalSweepGrace = 2 * time.Minute

	maxSweepPasses = 5
	sweepPageSize  = 100
	sweepBatchSize = 50
)

// RevokeSubject deletes the recorded grants of user, then every other tuple it
// holds. It returns nil only when a full read found nothing left.
func RevokeSubject(ctx context.Context, a Authorizer, user string, recorded []Tuple) error {
	if err := a.DeleteTuples(ctx, recorded); err != nil {
		return fmt.Errorf("delete recorded tuples of %s: %w", user, err)
	}
	clean, err := a.SweepSubject(ctx, user)
	if err != nil {
		return fmt.Errorf("sweep tuples of %s: %w", user, err)
	}
	if !clean {
		return fmt.Errorf("sweep tuples of %s: tuples keep appearing", user)
	}
	return nil
}

// SweepSubject implements Authorizer.
func (a *OpenFGAAuthorizer) SweepSubject(ctx context.Context, user string) (bool, error) {
	types, err := a.typesWithRelations(ctx)
	if err != nil {
		return false, err
	}
	for range maxSweepPasses {
		found := 0
		for _, typ := range types {
			tuples, err := a.readSubject(ctx, user, typ)
			if err != nil {
				return false, err
			}
			found += len(tuples)
			for batch := range slices.Chunk(tuples, sweepBatchSize) {
				if err := a.DeleteTuples(ctx, batch); err != nil {
					return false, err
				}
			}
		}
		if found == 0 {
			return true, nil
		}
	}
	return false, nil
}

func (a *OpenFGAAuthorizer) typesWithRelations(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, a.deadline)
	defer cancel()
	resp, err := a.fga.ReadAuthorizationModel(ctx).Options(client.ClientReadAuthorizationModelOptions{
		AuthorizationModelId: &a.modelID,
	}).Execute()
	if err != nil {
		return nil, a.wrapErr(ctx, err)
	}
	var types []string
	model := resp.GetAuthorizationModel()
	for _, td := range model.GetTypeDefinitions() {
		if len(td.GetRelations()) > 0 {
			types = append(types, td.GetType())
		}
	}
	if len(types) == 0 {
		return nil, fmt.Errorf("authz: model %s has no type with relations", a.modelID)
	}
	return types, nil
}

// readSubject returns every tuple user holds on objects of type typ.
func (a *OpenFGAAuthorizer) readSubject(ctx context.Context, user, typ string) ([]Tuple, error) {
	var out []Tuple
	token := ""
	for {
		page, err := a.readSubjectPage(ctx, user, typ, token)
		if err != nil {
			return nil, err
		}
		for _, t := range page.GetTuples() {
			obj, err := ParseObject(t.Key.Object)
			if err != nil {
				return nil, err
			}
			out = append(out, Tuple{User: t.Key.User, Relation: t.Key.Relation, Object: obj})
		}
		if token = page.GetContinuationToken(); token == "" {
			return out, nil
		}
	}
}

func (a *OpenFGAAuthorizer) readSubjectPage(ctx context.Context, user, typ, token string) (*client.ClientReadResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, a.deadline)
	defer cancel()
	opts := client.ClientReadOptions{
		PageSize:    openfga.PtrInt32(sweepPageSize),
		Consistency: openfga.CONSISTENCYPREFERENCE_HIGHER_CONSISTENCY.Ptr(),
	}
	if token != "" {
		opts.ContinuationToken = &token
	}
	resp, err := a.fga.Read(ctx).Body(client.ClientReadRequest{
		User:   &user,
		Object: openfga.PtrString(typ + ":"),
	}).Options(opts).Execute()
	if err != nil {
		return nil, a.wrapErr(ctx, err)
	}
	return resp, nil
}
