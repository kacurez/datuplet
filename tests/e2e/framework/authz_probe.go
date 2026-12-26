// Package framework — read-only OpenFGA probes for the authorization scenarios.
package framework

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
)

// SubjectTuples returns every tuple user (a "user:..." string) holds, on
// objects of every type of the pinned model.
func SubjectTuples(ctx context.Context, h *FGAHarness, user string) ([]authz.Tuple, error) {
	var model struct {
		AuthorizationModel struct {
			TypeDefinitions []struct {
				Type      string         `json:"type"`
				Relations map[string]any `json:"relations"`
			} `json:"type_definitions"`
		} `json:"authorization_model"`
	}
	if err := fgaCall(ctx, h, http.MethodGet, "/authorization-models/"+h.OpenFGAModelID, nil, &model); err != nil {
		return nil, err
	}
	if len(model.AuthorizationModel.TypeDefinitions) == 0 {
		return nil, fmt.Errorf("model %s has no types", h.OpenFGAModelID)
	}

	var out []authz.Tuple
	for _, td := range model.AuthorizationModel.TypeDefinitions {
		if len(td.Relations) == 0 {
			continue
		}
		token := ""
		for {
			req := map[string]any{
				"tuple_key":   map[string]string{"user": user, "object": td.Type + ":"},
				"page_size":   100,
				"consistency": "HIGHER_CONSISTENCY",
			}
			if token != "" {
				req["continuation_token"] = token
			}
			var page struct {
				Tuples []struct {
					Key struct {
						User     string `json:"user"`
						Relation string `json:"relation"`
						Object   string `json:"object"`
					} `json:"key"`
				} `json:"tuples"`
				ContinuationToken string `json:"continuation_token"`
			}
			if err := fgaCall(ctx, h, http.MethodPost, "/read", req, &page); err != nil {
				return nil, err
			}
			for _, t := range page.Tuples {
				obj, err := authz.ParseObject(t.Key.Object)
				if err != nil {
					return nil, err
				}
				out = append(out, authz.Tuple{User: t.Key.User, Relation: t.Key.Relation, Object: obj})
			}
			if token = page.ContinuationToken; token == "" {
				break
			}
		}
	}
	return out, nil
}

// fgaCall sends one request below the harness's OpenFGA store and decodes the
// JSON response into out.
func fgaCall(ctx context.Context, h *FGAHarness, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	url := strings.TrimRight(h.openFGAURL, "/") + "/stores/" + h.OpenFGAStoreID + path
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if h.openFGAToken != "" {
		req.Header.Set("Authorization", "Bearer "+h.openFGAToken)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, b)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
