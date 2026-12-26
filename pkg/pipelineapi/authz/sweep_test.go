package authz

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	sweepStore = "01JXXXXXXXXXXXXXXXXXXXXXXX"
	sweepModel = "01JXXXXXXXXXXXXXXXXXXXXXXY"
)

type wireTuple struct {
	User     string `json:"user"`
	Relation string `json:"relation"`
	Object   string `json:"object"`
}

// sweepFGA serves the model, read and write endpoints over tuples. Pages hold
// two tuples; reads must name a type and ask for higher consistency.
type sweepFGA struct {
	tuples  []wireTuple
	batches []int
	onWrite func()
}

func (f *sweepFGA) start(t *testing.T) *OpenFGAAuthorizer {
	t.Helper()
	reply := func(w http.ResponseWriter, body any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stores/"+sweepStore+"/authorization-models/"+sweepModel, func(w http.ResponseWriter, _ *http.Request) {
		rel := map[string]any{"ownership": map[string]any{"this": map[string]any{}}}
		reply(w, map[string]any{"authorization_model": map[string]any{
			"id": sweepModel, "schema_version": "1.1", "type_definitions": []any{
				map[string]any{"type": "user"},
				map[string]any{"type": "namespace", "relations": rel},
				map[string]any{"type": "lakekeeper_table", "relations": rel},
			}}})
	})
	mux.HandleFunc("POST /stores/"+sweepStore+"/read", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			TupleKey    wireTuple `json:"tuple_key"`
			PageSize    int       `json:"page_size"`
			Token       string    `json:"continuation_token"`
			Consistency string    `json:"consistency"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Consistency != "HIGHER_CONSISTENCY" || req.PageSize != 100 || !strings.HasSuffix(req.TupleKey.Object, ":") || req.TupleKey.Object == "user:" {
			t.Errorf("read request = %+v", req)
		}
		var match []any
		for _, tu := range f.tuples {
			if tu.User == req.TupleKey.User && strings.HasPrefix(tu.Object, req.TupleKey.Object) {
				match = append(match, map[string]any{"key": tu, "timestamp": "2026-01-01T00:00:00Z"})
			}
		}
		from, _ := strconv.Atoi(req.Token)
		to, next := min(from+2, len(match)), ""
		if to < len(match) {
			next = strconv.Itoa(to)
		}
		reply(w, map[string]any{"tuples": append([]any{}, match[from:to]...), "continuation_token": next})
	})
	mux.HandleFunc("POST /stores/"+sweepStore+"/write", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Deletes struct {
				TupleKeys []wireTuple `json:"tuple_keys"`
				OnMissing string      `json:"on_missing"`
			} `json:"deletes"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Deletes.OnMissing != "ignore" {
			t.Errorf("on_missing = %q", req.Deletes.OnMissing)
		}
		f.batches = append(f.batches, len(req.Deletes.TupleKeys))
		f.tuples = slices.DeleteFunc(f.tuples, func(tu wireTuple) bool { return slices.Contains(req.Deletes.TupleKeys, tu) })
		if f.onWrite != nil {
			f.onWrite()
		}
		reply(w, map[string]any{})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	a, err := NewOpenFGAAuthorizer(srv.URL, sweepStore, sweepModel, "", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestSweepSubject_PagesTypesAndBatches(t *testing.T) {
	other := wireTuple{"user:oidc~other", "ownership", "namespace:n0"}
	f := &sweepFGA{tuples: []wireTuple{other}}
	for i := range 60 {
		f.tuples = append(f.tuples, wireTuple{"user:oidc~run", "ownership", fmt.Sprintf("namespace:n%d", i)})
	}
	for i := range 3 {
		f.tuples = append(f.tuples, wireTuple{"user:oidc~run", "ownership", fmt.Sprintf("lakekeeper_table:w/t%d", i)})
	}
	clean, err := f.start(t).SweepSubject(context.Background(), "user:oidc~run")
	if err != nil || !clean {
		t.Fatalf("clean = %v, err = %v", clean, err)
	}
	if !slices.Equal(f.tuples, []wireTuple{other}) {
		t.Errorf("tuples left = %v", f.tuples)
	}
	if !slices.Equal(f.batches, []int{50, 10, 3}) {
		t.Errorf("delete batches = %v", f.batches)
	}
}

func TestSweepSubject_RepeatsUntilEmpty(t *testing.T) {
	f := &sweepFGA{tuples: []wireTuple{{"user:oidc~run", "ownership", "namespace:a"}}}
	refills := 2
	f.onWrite = func() {
		if refills--; refills >= 0 {
			f.tuples = append(f.tuples, wireTuple{"user:oidc~run", "ownership", "namespace:b"})
		}
	}
	clean, err := f.start(t).SweepSubject(context.Background(), "user:oidc~run")
	if err != nil || !clean || len(f.tuples) != 0 {
		t.Fatalf("clean = %v, err = %v, left = %v", clean, err, f.tuples)
	}
}

func TestSweepSubject_GivesUpAfterFivePasses(t *testing.T) {
	f := &sweepFGA{tuples: []wireTuple{{"user:oidc~run", "ownership", "namespace:a"}}}
	f.onWrite = func() {
		f.tuples = append(f.tuples, wireTuple{"user:oidc~run", "ownership", "namespace:b"})
	}
	a := f.start(t)
	clean, err := a.SweepSubject(context.Background(), "user:oidc~run")
	if err != nil || clean || len(f.batches) != 5 {
		t.Fatalf("clean = %v, err = %v, passes = %d; want not clean after 5", clean, err, len(f.batches))
	}
	if err := RevokeSubject(context.Background(), a, "user:oidc~run", nil); err == nil {
		t.Error("RevokeSubject accepted an unclean sweep")
	}
}
