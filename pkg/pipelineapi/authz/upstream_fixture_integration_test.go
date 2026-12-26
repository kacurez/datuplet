//go:build integration

package authz

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/lakekeepertest"
)

type upstreamFGA struct {
	URL, StoreID, ModelID string
}

// startUpstreamFGA returns an OpenFGA server holding the store, model and pin
// that `lakekeeper migrate` writes.
func startUpstreamFGA(t *testing.T) upstreamFGA {
	t.Helper()
	baseURL := lakekeepertest.StartMigrated(t).OpenFGAURL
	storeID, modelID, err := resolvePin(context.Background(), baseURL, "", lakekeepertest.StoreName, lakekeepertest.ModelVersion)
	if err != nil {
		t.Fatalf("resolve upstream store and model: %v", err)
	}
	return upstreamFGA{URL: baseURL, StoreID: storeID, ModelID: modelID}
}

func TestUpstreamModelFixture(t *testing.T) {
	fga := startUpstreamFGA(t)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(fmt.Sprintf("%s/stores/%s/authorization-models/%s", fga.URL, fga.StoreID, fga.ModelID))
	if err != nil {
		t.Fatalf("get model: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get model: HTTP %d", resp.StatusCode)
	}
	var out struct {
		Model struct {
			Types []struct {
				Type      string                     `json:"type"`
				Relations map[string]json.RawMessage `json:"relations"`
			} `json:"type_definitions"`
		} `json:"authorization_model"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode model: %v", err)
	}
	relations := map[string]map[string]json.RawMessage{}
	for _, td := range out.Model.Types {
		relations[td.Type] = td.Relations
	}
	for typ, want := range RequiredRelations {
		for _, rel := range want {
			if _, ok := relations[typ][rel]; !ok {
				t.Errorf("model %s has no relation %s#%s", fga.ModelID, typ, rel)
			}
		}
	}
}

func TestResolveStoreAndModel_UpstreamModel(t *testing.T) {
	fga := startUpstreamFGA(t)
	storeID, modelID, err := ResolveStoreAndModel(context.Background(), fga.URL, "", lakekeepertest.StoreName, lakekeepertest.ModelVersion)
	if err != nil || storeID != fga.StoreID || modelID != fga.ModelID {
		t.Fatalf("got (%q, %q, %v), want (%q, %q, nil)", storeID, modelID, err, fga.StoreID, fga.ModelID)
	}
}
