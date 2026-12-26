package authztest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
)

const (
	StoreName    = "datuplet"
	StoreID      = "01JXXXXXXXXXXXXXXXXXXXXXXX"
	ModelID      = "01JXXXXXXXXXXXXXXXXXXXXXXY"
	ModelVersion = "4.4"
)

// OpenFGA is a fake OpenFGA HTTP API holding one store and one model. The
// store is on the second page of the store list. Every Check is denied.
type OpenFGA struct {
	URL string
	// Pinned decides whether the model version-pin tuple exists.
	Pinned atomic.Bool
}

// NewOpenFGA starts an unpinned fake whose model has every required relation
// except omit, given as "type#relation".
func NewOpenFGA(t *testing.T, omit ...string) *OpenFGA {
	t.Helper()
	var types []map[string]any
	for typ, relations := range authz.RequiredRelations {
		defs := map[string]any{}
		for _, rel := range relations {
			if !slices.Contains(omit, typ+"#"+rel) {
				defs[rel] = map[string]any{"this": map[string]any{}}
			}
		}
		types = append(types, map[string]any{"type": typ, "relations": defs})
	}

	f := &OpenFGA{}
	reply := func(w http.ResponseWriter, body any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stores", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("continuation_token") != "page+2=" {
			reply(w, map[string]any{
				"stores":             []map[string]string{{"id": "other", "name": "other"}},
				"continuation_token": "page+2=",
			})
			return
		}
		reply(w, map[string]any{"stores": []map[string]string{{"id": StoreID, "name": StoreName}}})
	})
	mux.HandleFunc("POST /stores/"+StoreID+"/read", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			TupleKey struct{ Object string } `json:"tuple_key"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		tuples := []any{}
		if f.Pinned.Load() && strings.HasSuffix(req.TupleKey.Object, "-"+ModelVersion) {
			tuples = append(tuples, map[string]any{"key": map[string]string{"user": "auth_model_id:" + ModelID}})
		}
		reply(w, map[string]any{"tuples": tuples})
	})
	mux.HandleFunc("GET /stores/"+StoreID+"/authorization-models/"+ModelID, func(w http.ResponseWriter, _ *http.Request) {
		reply(w, map[string]any{"authorization_model": map[string]any{"id": ModelID, "type_definitions": types}})
	})
	mux.HandleFunc("GET /stores/"+StoreID+"/changes", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, map[string]any{"changes": []any{map[string]any{"tuple_key": map[string]string{"object": "server:abc-123"}}}})
	})
	mux.HandleFunc("POST /stores/"+StoreID+"/check", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, map[string]bool{"allowed": false})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	f.URL = srv.URL
	return f
}
