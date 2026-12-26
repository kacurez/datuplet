package authz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// RequiredRelations lists, per type, the relations Datuplet checks or writes.
// A model that lacks one of them is refused.
var RequiredRelations = map[string][]string{
	"project":   {RelationProjectAdmin, RelationSecurityAdmin, RelationDataAdmin, RelationSelect, "describe_effective"},
	"warehouse": {RelationCreate, RelationWrite, RelationSelect, RelationModify},
	"server":    {"admin"},
}

// Connect resolves and validates the store and model, then returns an
// Authorizer pinned to them. deadline bounds each authorizer call.
func Connect(ctx context.Context, fgaURL, apiKey, storeName, modelVersion string, deadline time.Duration) (*OpenFGAAuthorizer, error) {
	storeID, modelID, err := ResolveStoreAndModel(ctx, fgaURL, apiKey, storeName, modelVersion)
	if err != nil {
		return nil, err
	}
	return NewOpenFGAAuthorizer(fgaURL, storeID, modelID, apiKey, deadline)
}

// ResolveStoreAndModel queries OpenFGA for the store_id (by name) and model_id
// (via the version-pin tuple `model_version:collaboration-<version>` → openfga_id → auth_model_id:<id>),
// and validates the model with ValidateModel.
func ResolveStoreAndModel(ctx context.Context, fgaURL, apiKey, storeName, modelVersion string) (storeID, modelID string, err error) {
	storeID, modelID, err = resolvePin(ctx, fgaURL, apiKey, storeName, modelVersion)
	if err != nil {
		return "", "", err
	}
	if err := ValidateModel(ctx, fgaURL, apiKey, storeID, modelID); err != nil {
		return "", "", err
	}
	return storeID, modelID, nil
}

func resolvePin(ctx context.Context, fgaURL, apiKey, storeName, modelVersion string) (storeID, modelID string, err error) {
	storeID, err = findStore(ctx, fgaURL, apiKey, storeName)
	if err != nil {
		return "", "", err
	}

	pinObj := fmt.Sprintf("model_version:collaboration-%s", modelVersion)
	var rr struct {
		Tuples []struct {
			Key struct {
				User string `json:"user"`
			} `json:"key"`
		} `json:"tuples"`
	}
	if err := fgaRequest(ctx, http.MethodPost, fgaURL, "/stores/"+storeID+"/read", apiKey, map[string]any{
		"tuple_key": map[string]string{"relation": "openfga_id", "object": pinObj},
	}, &rr); err != nil {
		return "", "", fmt.Errorf("read pin: %w", err)
	}
	if len(rr.Tuples) == 0 {
		return "", "", fmt.Errorf("FGA pin tuple for %s not found", pinObj)
	}
	modelID, ok := strings.CutPrefix(rr.Tuples[0].Key.User, "auth_model_id:")
	if !ok || modelID == "" {
		return "", "", fmt.Errorf("malformed pin tuple user: %q", rr.Tuples[0].Key.User)
	}
	return storeID, modelID, nil
}

func findStore(ctx context.Context, fgaURL, apiKey, storeName string) (string, error) {
	token := ""
	for {
		path := "/stores?page_size=100"
		if token != "" {
			path += "&continuation_token=" + url.QueryEscape(token)
		}
		var page struct {
			Stores []struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"stores"`
			ContinuationToken string `json:"continuation_token"`
		}
		if err := fgaRequest(ctx, http.MethodGet, fgaURL, path, apiKey, nil, &page); err != nil {
			return "", fmt.Errorf("list stores: %w", err)
		}
		for _, s := range page.Stores {
			if s.Name == storeName {
				return s.ID, nil
			}
		}
		if page.ContinuationToken == "" {
			return "", fmt.Errorf("FGA store %q not found", storeName)
		}
		token = page.ContinuationToken
	}
}

// ValidateModel reads the model and returns an error naming every relation of
// RequiredRelations it lacks.
func ValidateModel(ctx context.Context, fgaURL, apiKey, storeID, modelID string) error {
	var out struct {
		Model struct {
			Types []struct {
				Type      string                     `json:"type"`
				Relations map[string]json.RawMessage `json:"relations"`
			} `json:"type_definitions"`
		} `json:"authorization_model"`
	}
	if err := fgaRequest(ctx, http.MethodGet, fgaURL, "/stores/"+storeID+"/authorization-models/"+modelID, apiKey, nil, &out); err != nil {
		return fmt.Errorf("read model %s: %w", modelID, err)
	}
	have := map[string]map[string]json.RawMessage{}
	for _, td := range out.Model.Types {
		have[td.Type] = td.Relations
	}
	var missing []string
	for typ, relations := range RequiredRelations {
		for _, rel := range relations {
			if _, ok := have[typ][rel]; !ok {
				missing = append(missing, typ+"#"+rel)
			}
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return fmt.Errorf("FGA model %s lacks required relations: %s", modelID, strings.Join(missing, ", "))
	}
	return nil
}

func fgaRequest(ctx context.Context, method, fgaURL, path, apiKey string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(fgaURL, "/")+path, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, b)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
