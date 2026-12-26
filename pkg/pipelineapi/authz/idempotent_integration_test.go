//go:build integration

package authz

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	openfga "github.com/openfga/go-sdk"
	"github.com/openfga/go-sdk/client"
)

func TestTupleWritesAreIdempotent(t *testing.T) {
	fga := startUpstreamFGA(t)
	a, err := NewOpenFGAAuthorizer(fga.URL, fga.StoreID, fga.ModelID, "", 10*time.Second)
	if err != nil {
		t.Fatalf("authorizer: %v", err)
	}
	ctx := context.Background()

	cases := []struct {
		name   string
		before []string
		delete bool
		ops    int
		want   []string
	}{
		{name: "write twice", ops: 2, want: []string{"create", "write"}},
		{name: "write when one exists", before: []string{"create"}, ops: 1, want: []string{"create", "write"}},
		{name: "write when only write exists", before: []string{"write"}, ops: 1, want: []string{"create", "write"}},
		{name: "delete when one is missing", before: []string{"write"}, delete: true, ops: 1},
		{name: "delete when only create exists", before: []string{"create"}, delete: true, ops: 1},
		{name: "delete twice", before: []string{"create", "write"}, delete: true, ops: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			user := UserObject(uuid.NewString()).String()
			obj := Object{kind: "warehouse", id: uuid.NewString()}
			grant := func(relations ...string) []Tuple {
				var out []Tuple
				for _, r := range relations {
					out = append(out, Tuple{User: user, Relation: r, Object: obj})
				}
				return out
			}
			if err := a.WriteTuples(ctx, grant(tc.before...)); err != nil {
				t.Fatalf("seed: %v", err)
			}
			apply := a.WriteTuples
			if tc.delete {
				apply = a.DeleteTuples
			}
			for i := range tc.ops {
				if err := apply(ctx, grant("create", "write")); err != nil {
					t.Fatalf("call %d: %v", i+1, err)
				}
			}

			resp, err := a.fga.Read(ctx).Body(client.ClientReadRequest{
				User:   openfga.PtrString(user),
				Object: openfga.PtrString(obj.String()),
			}).Execute()
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			var got []string
			for _, tuple := range resp.GetTuples() {
				got = append(got, tuple.Key.Relation)
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("relations = %v, want %v", got, tc.want)
			}
		})
	}
}
