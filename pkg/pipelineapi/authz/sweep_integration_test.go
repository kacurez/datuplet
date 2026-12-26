//go:build integration

package authz

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestSweepSubject_UpstreamModel(t *testing.T) {
	fga := startUpstreamFGA(t)
	a, err := NewOpenFGAAuthorizer(fga.URL, fga.StoreID, fga.ModelID, "", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	user, other := UserObject(uuid.NewString()).String(), UserObject(uuid.NewString()).String()
	tuples := func(user string) []Tuple {
		return []Tuple{
			{User: user, Relation: "ownership", Object: Object{kind: "namespace", id: "x"}},
			{User: user, Relation: "ownership", Object: Object{kind: "lakekeeper_table", id: "w/t"}},
			{User: user, Relation: "create", Object: Object{kind: "warehouse", id: "w"}},
			{User: user, Relation: "write", Object: Object{kind: "warehouse", id: "w"}},
		}
	}
	for _, u := range []string{user, other} {
		if err := a.WriteTuples(ctx, tuples(u)); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	clean, err := a.SweepSubject(ctx, user)
	if err != nil || !clean {
		t.Fatalf("SweepSubject = %v, %v", clean, err)
	}
	for u, want := range map[string]int{user: 0, other: 4} {
		got := 0
		for _, typ := range []string{"namespace", "lakekeeper_table", "warehouse"} {
			held, err := a.readSubject(ctx, u, typ)
			if err != nil {
				t.Fatal(err)
			}
			got += len(held)
		}
		if got != want {
			t.Errorf("%s holds %d tuples, want %d", u, got, want)
		}
	}
}
