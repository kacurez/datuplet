package authz_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
)

func TestResolveStoreAndModel(t *testing.T) {
	tests := []struct {
		name, store string
		pinned      bool
		omit        []string
		wantErrs    []string
	}{
		{name: "pin present, store on second page", store: authztest.StoreName, pinned: true},
		{name: "no store", store: "absent", pinned: true, wantErrs: []string{`store "absent" not found`}},
		{name: "no pin", store: authztest.StoreName, wantErrs: []string{"collaboration-" + authztest.ModelVersion + " not found"}},
		{
			name: "missing relations", store: authztest.StoreName, pinned: true,
			omit:     []string{"project#select", "server#admin"},
			wantErrs: []string{"lacks required relations: project#select, server#admin"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fga := authztest.NewOpenFGA(t, tc.omit...)
			fga.Pinned.Store(tc.pinned)
			storeID, modelID, err := authz.ResolveStoreAndModel(context.Background(), fga.URL, "key", tc.store, authztest.ModelVersion)
			if len(tc.wantErrs) == 0 {
				if err != nil || storeID != authztest.StoreID || modelID != authztest.ModelID {
					t.Fatalf("got (%q, %q, %v)", storeID, modelID, err)
				}
				return
			}
			if err == nil {
				t.Fatal("want an error")
			}
			for _, want := range tc.wantErrs {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

func TestResolveStoreAndModel_HTTPError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"code":"unauthenticated"}`, http.StatusUnauthorized)
	}))
	defer srv.Close()
	_, _, err := authz.ResolveStoreAndModel(context.Background(), srv.URL, "wrong", "datuplet", "4.4")
	if err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("err = %v, want HTTP 401", err)
	}
}
