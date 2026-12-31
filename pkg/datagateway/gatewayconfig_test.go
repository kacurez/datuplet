package datagateway

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// operatorShapeYAML mirrors what the operator's generateGatewayConfig
// (pkg/k8s/controllers/pipelinerun_jobs.go) renders for a component with a
// bucket output, a table output with columns and partitioning, a referenced
// secret and a lakekeeper catalog.
const operatorShapeYAML = `component: load
config:
  token: $[api_token]
  url: https://example.test/api
gateway:
  chunk_size: 16777216
  target_file_size: 67108864
  buffer_size: 1048576
  row_group_size: 2048
inputs:
  - table: staging.users
    alias: u
lakekeeper_url: http://lakekeeper.lakekeeper.svc.cluster.local:8181/catalog
outputs:
  - bucket: raw
  - table: curated.orders
    alias: orders_out
    write:
      mode: append
    partitionBy:
      - column: created
        transform: day
    columns:
      - name: id
        type: long
      - name: name
        type: string
pipeline: shop
pipeline_api_jwks_url: http://pipeline-api.datuplet.svc.cluster.local:8081/api/v1/auth/jwks.json
project_id: 7d9f3a52-1111-4222-8333-444455556666
run_id: 0b1c2d3e-aaaa-bbbb-cccc-1234567890ab
run_time_ms: 1767323045000
secrets_dir: /var/run/secrets/datuplet
`

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "gateway.yaml")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadConfigFile_OperatorShape(t *testing.T) {
	p := writeTemp(t, operatorShapeYAML)
	cfg, err := LoadConfigFile(p, "/run/token", "/etc/podinfo/annotations")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}

	if cfg.RunID != "0b1c2d3e-aaaa-bbbb-cccc-1234567890ab" {
		t.Errorf("RunID = %q", cfg.RunID)
	}
	if want := "http://lakekeeper.lakekeeper.svc.cluster.local:8181/catalog"; cfg.LakekeeperURL != want {
		t.Errorf("LakekeeperURL = %q, want %q", cfg.LakekeeperURL, want)
	}
	if want := "http://pipeline-api.datuplet.svc.cluster.local:8081/api/v1/auth/jwks.json"; cfg.PipelineAPIJWKSURL != want {
		t.Errorf("PipelineAPIJWKSURL = %q, want %q", cfg.PipelineAPIJWKSURL, want)
	}
	if cfg.RunTokenPath != "/run/token" || cfg.PodAnnotationsPath != "/etc/podinfo/annotations" {
		t.Errorf("paths = %q / %q", cfg.RunTokenPath, cfg.PodAnnotationsPath)
	}
	if cfg.SecretsDir != "/var/run/secrets/datuplet" {
		t.Errorf("SecretsDir = %q", cfg.SecretsDir)
	}
	if cfg.ProjectID != "7d9f3a52-1111-4222-8333-444455556666" {
		t.Errorf("ProjectID = %q", cfg.ProjectID)
	}
	if cfg.PipelineName != "shop" || cfg.ComponentName != "load" {
		t.Errorf("pipeline/component = %q/%q", cfg.PipelineName, cfg.ComponentName)
	}
	if want := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC); !cfg.RunTime.Equal(want) {
		t.Errorf("RunTime = %v, want %v", cfg.RunTime, want)
	}
	if want := []iospec.Input{{Table: "staging.users", Alias: "u"}}; !reflect.DeepEqual(cfg.Inputs, want) {
		t.Errorf("Inputs = %+v, want %+v", cfg.Inputs, want)
	}
	wantOut := []iospec.Output{{Bucket: "raw"}, {
		Table:       "curated.orders",
		Alias:       "orders_out",
		Write:       &iospec.Write{Mode: "append"},
		PartitionBy: []iospec.PartitionField{{Column: "created", Transform: "day"}},
		Columns:     []iospec.Column{{Name: "id", Type: "long"}, {Name: "name", Type: "string"}},
	}}
	if !reflect.DeepEqual(cfg.Outputs, wantOut) {
		t.Errorf("Outputs = %+v, want %+v", cfg.Outputs, wantOut)
	}

	if cfg.BufferSize != 1<<20 || cfg.RowGroupSize != 2048 {
		t.Errorf("BufferSize, RowGroupSize = %d, %d", cfg.BufferSize, cfg.RowGroupSize)
	}
	if cfg.ChunkSize != 16<<20 || cfg.TargetFileSize != 64<<20 {
		t.Errorf("sizes = chunk %d target %d",
			cfg.ChunkSize, cfg.TargetFileSize)
	}
	if string(cfg.ComponentCfg) != `{"token":"$[api_token]","url":"https://example.test/api"}` {
		t.Errorf("ComponentCfg = %s", cfg.ComponentCfg)
	}
}

func TestLoadConfigFile_Defaults(t *testing.T) {
	p := writeTemp(t, "run_id: r1\n")
	cfg, err := LoadConfigFile(p, "", "")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	if cfg.ChunkSize != 32<<20 {
		t.Errorf("ChunkSize = %d, want 32 MiB", cfg.ChunkSize)
	}
	if cfg.TargetFileSize != 128<<20 {
		t.Errorf("TargetFileSize = %d, want 128 MiB", cfg.TargetFileSize)
	}
}

func TestLoadConfigFile_Errors(t *testing.T) {
	if _, err := LoadConfigFile(filepath.Join(t.TempDir(), "missing.yaml"), "", ""); err == nil {
		t.Error("missing file: want error")
	}
	for _, tc := range []struct{ name, yaml, want string }{
		{"bad yaml", "run_id: [unterminated", "failed to parse config file"},
		{"unknown field", "run_id: r\ncomponent_name: c\n", `unknown field "component_name"`},
		{"unknown nested field", "gateway: {chunk: 1}\n", `unknown field "chunk"`},
		{"old outputs", "outputs: {default_bucket: raw}\n", "outputs is a list of entries"},
		{"unknown entry field", "outputs: [{bucket: raw, write_mode: APPEND}]\n", `unknown field "write_mode"`},
		{"row group too small", "gateway: {row_group_size: 1}\n", "gateway.row_group_size=1 is not in 1024-1048576"},
		{"row group too large", "gateway: {row_group_size: 1048577}\n", "gateway.row_group_size=1048577 is not in"},
		{"negative buffer", "gateway: {buffer_size: -1}\n", "gateway.buffer_size=-1 is not in 1048576-1073741824"},
		{"buffer too large", "gateway: {buffer_size: 1073741825}\n", "gateway.buffer_size=1073741825 is not in"},
		{"bad entry", "inputs: [{table: users}]\n", `inputs[0].table: table "users" must be <bucket>.<table>`},
		{"unavailable strategy", "outputs: [{table: raw.a, write: {mode: upsert, key: [id], strategy: copy_on_write}}]\n", `outputs[0].write.strategy: write.strategy copy_on_write is not available yet`},
		{"upsert without key", "outputs: [{table: raw.a, write: {mode: upsert}}]\n", "outputs[0].write.key: write.mode upsert needs write.key"},
		{"negative key cap", "gateway: {upsert_max_keys: -1}\n", "gateway.upsert_max_keys=-1 is not in"},
		{"zero key cap", "gateway: {upsert_max_keys: 0}\n", "gateway.upsert_max_keys=0 is not in"},
		{"zero pending cap", "gateway: {max_pending_delete_keys: 0}\n", "gateway.max_pending_delete_keys=0 is not in"},
	} {
		if _, err := LoadConfigFile(writeTemp(t, tc.yaml), "", ""); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want %q", tc.name, err, tc.want)
		}
	}
}
