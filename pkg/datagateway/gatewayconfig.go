package datagateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// GatewayConfig is the gateway's configuration file. The controller writes it
// (generateGatewayConfig in pkg/k8s/controllers); an unknown field is an error.
type GatewayConfig struct {
	RunID     string `yaml:"run_id"`
	ProjectID string `yaml:"project_id,omitempty"`  // see Config.ProjectID
	Pipeline  string `yaml:"pipeline,omitempty"`    // empty for a preview, which runs an inline spec
	Component string `yaml:"component,omitempty"`   // pipeline component instance name
	RunTimeMs int64  `yaml:"run_time_ms,omitempty"` // the run's trigger time, the same for every stage and retry

	// TableMaintenance opens the maintenance RPCs (rewrite manifests, expire
	// snapshots, delete orphan files). Written by the controller only for
	// iceberg-maintenance stages; never read from user config.
	TableMaintenance bool   `yaml:"table_maintenance,omitempty"`
	LakekeeperURL    string `yaml:"lakekeeper_url,omitempty"` // Lakekeeper REST catalog base URL
	// PipelineAPIJWKSURL is the JWKS endpoint pipeline-api serves.
	// The operator injects this whenever LakekeeperURL is set; DG validates
	// the mounted run-token JWT against it at boot. NewServerV2 fail-closes
	// when this is empty but RunTokenPath is set.
	PipelineAPIJWKSURL string `yaml:"pipeline_api_jwks_url,omitempty"`
	// SecretsDir is the directory where $[name] secret references are resolved from.
	// One file per name; file contents == value. Leave empty to disable resolution.
	SecretsDir string `yaml:"secrets_dir,omitempty"`

	// Preview is set only for a preview run (see Config.Preview).
	Preview *PreviewConfig `yaml:"preview,omitempty"`

	// Inputs and Outputs are the component's entries as in the pipeline doc.
	Inputs  []iospec.Input  `yaml:"inputs,omitempty"`
	Outputs []iospec.Output `yaml:"outputs,omitempty"`

	Config  map[string]any  `yaml:"config,omitempty"` // component-specific config
	Gateway GatewaySettings `yaml:"gateway"`
}

// GatewaySettings are the size knobs of the data plane, in bytes unless they
// say otherwise.
type GatewaySettings struct {
	ChunkSize      int64 `yaml:"chunk_size"`       // Component chunk size (default: 32MB)
	TargetFileSize int64 `yaml:"target_file_size"` // Parquet file rotation size (default: 128MB)
	BufferSize     int64 `yaml:"buffer_size"`      // see WriterSpec.BufferBytes
	RowGroupSize   int64 `yaml:"row_group_size"`   // rows, see WriterSpec.RowGroupRows

	UpsertMaxKeys        *int64 `yaml:"upsert_max_keys,omitempty"`         // see Config.UpsertMaxKeys
	MaxPendingDeleteKeys *int64 `yaml:"max_pending_delete_keys,omitempty"` // see Config.MaxPendingDeleteKeys
}

// LoadGatewayConfigFile strictly parses and validates the gateway YAML at
// path and applies the gateway size defaults. An empty path yields a zero
// config with defaults.
func LoadGatewayConfigFile(path string) (*GatewayConfig, error) {
	var cfg GatewayConfig

	// Load config file if provided
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("failed to read config file: %w", err)
		}
		if err := iospec.DecodeYAML(data, &cfg); err != nil {
			return nil, fmt.Errorf("failed to parse config file: %w", err)
		}
		var errs []error
		for _, f := range slices.Concat(iospec.ValidateInputs("inputs", cfg.Inputs), iospec.ValidateOutputs("outputs", cfg.Outputs),
			iospec.ValidateRowGroupSettings("gateway.buffer_size", cfg.Gateway.BufferSize, "gateway.row_group_size", cfg.Gateway.RowGroupSize),
			iospec.ValidateUpsertSettings("gateway.upsert_max_keys", cfg.Gateway.UpsertMaxKeys, "gateway.max_pending_delete_keys", cfg.Gateway.MaxPendingDeleteKeys)) {
			errs = append(errs, fmt.Errorf("%s: %s", f.Path, f.Message))
		}
		if len(errs) > 0 {
			return nil, fmt.Errorf("invalid config file: %w", errors.Join(errs...))
		}
	}

	// Apply gateway defaults
	if cfg.Gateway.ChunkSize <= 0 {
		cfg.Gateway.ChunkSize = 32 * 1024 * 1024 // 32MB
	}
	if cfg.Gateway.TargetFileSize <= 0 {
		cfg.Gateway.TargetFileSize = 128 * 1024 * 1024 // 128MB
	}
	return &cfg, nil
}

// LoadConfigFile loads the gateway YAML into a Config (the datagateway
// binary's loader). The caller defaults an empty RunID or ComponentName.
func LoadConfigFile(configPath, runTokenPath, podAnnotationsPath string) (*Config, error) {
	cfg, err := LoadGatewayConfigFile(configPath)
	if err != nil {
		return nil, err
	}
	return cfg.ToConfig(runTokenPath, podAnnotationsPath), nil
}

// ToConfig converts the parsed YAML into the gateway Config.
func (cfg *GatewayConfig) ToConfig(runTokenPath, podAnnotationsPath string) *Config {
	// Encode component config as JSON
	componentCfgJSON, err := json.Marshal(cfg.Config)
	if err != nil {
		componentCfgJSON = []byte("{}")
	}

	out := &Config{
		RunID:                cfg.RunID,
		ProjectID:            cfg.ProjectID,
		PipelineName:         cfg.Pipeline,
		ComponentName:        cfg.Component,
		TableMaintenance:     cfg.TableMaintenance,
		Inputs:               cfg.Inputs,
		Outputs:              cfg.Outputs,
		ComponentCfg:         componentCfgJSON,
		ChunkSize:            cfg.Gateway.ChunkSize,
		TargetFileSize:       cfg.Gateway.TargetFileSize,
		BufferSize:           cfg.Gateway.BufferSize,
		RowGroupSize:         cfg.Gateway.RowGroupSize,
		UpsertMaxKeys:        deref(cfg.Gateway.UpsertMaxKeys),
		MaxPendingDeleteKeys: deref(cfg.Gateway.MaxPendingDeleteKeys),
		LakekeeperURL:        cfg.LakekeeperURL,
		PipelineAPIJWKSURL:   cfg.PipelineAPIJWKSURL,
		RunTokenPath:         runTokenPath,
		PodAnnotationsPath:   podAnnotationsPath,
		SecretsDir:           cfg.SecretsDir,
		Preview:              cfg.Preview,
	}
	if cfg.RunTimeMs != 0 {
		out.RunTime = time.UnixMilli(cfg.RunTimeMs).UTC()
	}
	return out
}

// deref returns *p, 0 if p is nil.
func deref(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}
