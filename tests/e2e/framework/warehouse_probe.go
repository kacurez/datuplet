// Package framework — raw catalog status probes and a second, real warehouse
// for the authorization scenarios.
package framework

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"time"

	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
)

// CatalogPrefix asks for warehouse's catalog config as token and returns the
// HTTP status and, on 200, the path prefix of the warehouse's catalog routes.
func CatalogPrefix(ctx context.Context, h *FGAHarness, token, warehouse string) (string, int, error) {
	var cfg struct {
		Defaults  map[string]string `json:"defaults"`
		Overrides map[string]string `json:"overrides"`
	}
	status, err := lakekeeperCall(ctx, h, token, http.MethodGet,
		h.CatalogURI()+"/v1/config?warehouse="+url.QueryEscape(warehouse), &cfg)
	if err != nil || status != http.StatusOK {
		return "", status, err
	}
	prefix := cfg.Overrides["prefix"]
	if prefix == "" {
		prefix = cfg.Defaults["prefix"]
	}
	if prefix == "" {
		return "", status, fmt.Errorf("catalog config of warehouse %s has no prefix", warehouse)
	}
	return prefix, status, nil
}

// LoadTableStatus loads namespace.table as token and returns the HTTP status.
func LoadTableStatus(ctx context.Context, h *FGAHarness, token, prefix, namespace, table string) (int, error) {
	return lakekeeperCall(ctx, h, token, http.MethodGet,
		h.CatalogURI()+"/v1/"+url.PathEscape(prefix)+"/namespaces/"+url.PathEscape(namespace)+"/tables/"+url.PathEscape(table), nil)
}

// ProvisionWarehouse creates a bucket and a warehouse of the same name in the
// harness's lakekeeper project. The returned function deletes both; the
// warehouse has to be empty by then.
func ProvisionWarehouse(ctx context.Context, h *FGAHarness, name string) (func(context.Context) error, error) {
	cfg := FGABootstrapConfig{}.Defaults()
	// rc, the client in the RustFS image, reads the alias from RC_HOST_<alias>.
	rc := func(ctx context.Context, args string) error {
		script := fmt.Sprintf("RC_CONFIG_DIR=/tmp/.rc RC_HOST_e2e=http://%s:%s@127.0.0.1:9000 rc %s",
			cfg.S3AccessKey, cfg.S3SecretKey, args)
		out, err := exec.CommandContext(ctx, "kubectl", "exec", "-n", e2eControlNamespace(), "statefulset/datuplet-dev-object-store",
			"--", "sh", "-c", script).CombinedOutput()
		if err != nil {
			return fmt.Errorf("rc %s: %w\n%s", args, err, out)
		}
		return nil
	}
	if err := rc(ctx, "bucket create e2e/"+name); err != nil {
		return nil, err
	}
	removeBucket := func(ctx context.Context) error { return rc(ctx, "bucket remove --force e2e/"+name) }
	if err := h.LakekeeperManager.EnsureS3WarehouseInProject(ctx, h.LakekeeperProjectID, name, lakekeeper.S3WarehouseProfile{
		Bucket:    name,
		Endpoint:  cfg.S3Endpoint,
		AccessKey: cfg.S3AccessKey,
		SecretKey: cfg.S3SecretKey,
	}); err != nil {
		_ = removeBucket(ctx)
		return nil, err
	}
	return func(ctx context.Context) error {
		if err := deleteWarehouse(ctx, h, name); err != nil {
			return err
		}
		return removeBucket(ctx)
	}, nil
}

func deleteWarehouse(ctx context.Context, h *FGAHarness, name string) error {
	token, err := serviceTokenMinter(h.Signer)()
	if err != nil {
		return err
	}
	base := strings.TrimSuffix(h.CatalogURI(), "/catalog") + "/management/v1/warehouse"
	var list struct {
		Warehouses []lakekeeper.Warehouse `json:"warehouses"`
	}
	status, err := lakekeeperCall(ctx, h, token, http.MethodGet, base, &list)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("list warehouses: HTTP %d: %w", status, err)
	}
	for _, w := range list.Warehouses {
		if w.Name != name {
			continue
		}
		status, err := lakekeeperCall(ctx, h, token, http.MethodDelete, base+"/"+w.ID+"?force=true", nil)
		if err != nil || status/100 != 2 {
			return fmt.Errorf("delete warehouse %s: HTTP %d: %w", name, status, err)
		}
		return nil
	}
	return fmt.Errorf("warehouse %s not listed", name)
}

// lakekeeperCall sends one request scoped to the harness's project and returns
// the status; a 200 body is decoded into out when out is non-nil.
func lakekeeperCall(ctx context.Context, h *FGAHarness, token, method, target string, out any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("x-project-id", h.LakekeeperProjectID)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if out != nil && resp.StatusCode == http.StatusOK {
		return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}
