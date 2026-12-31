package datagateway

import (
	"time"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// Config contains the gateway server configuration.
type Config struct {
	RunID string `yaml:"run_id,omitempty"` // Unique run identifier for this pipeline execution
	// ProjectID is the Datuplet project UUID; empty outside a project
	// namespace. The run token's project_id claim is the Lakekeeper project,
	// a different identifier.
	ProjectID     string    `yaml:"project_id,omitempty"`
	PipelineName  string    `yaml:"pipeline,omitempty"` // empty for a preview
	ComponentName string    `yaml:"component,omitempty"`
	RunTime       time.Time `yaml:"run_time,omitempty"` // when the run was triggered; zero if unknown
	// TableMaintenance: see GatewayConfig.TableMaintenance.
	TableMaintenance bool `yaml:"table_maintenance,omitempty"`

	// Inputs and Outputs are the tables and buckets the component declared.
	Inputs  []iospec.Input  `yaml:"inputs,omitempty"`
	Outputs []iospec.Output `yaml:"outputs,omitempty"`

	// Processors apply to all outputs
	Processors []ProcessorConfig `yaml:"processors,omitempty"`

	// Preview is set only for a preview run; RowLimit caps rows kept per
	// output table.
	Preview *PreviewConfig `yaml:"preview,omitempty"`

	ComponentCfg   []byte `yaml:"config,omitempty"` // Component-specific JSON config
	ChunkSize      int64  `yaml:"chunk_size,omitempty"`
	BufferSize     int64  `yaml:"buffer_size,omitempty"`
	RowGroupSize   int64  `yaml:"row_group_size,omitempty"`
	TargetFileSize int64  `yaml:"target_file_size,omitempty"`
	HTTPAddr       string `yaml:"http_addr,omitempty"`

	// LocalDataDir (tests only; not serialized): with no LakekeeperURL,
	// writer data prefixes are <LocalDataDir>/<bucket>/<table>/data/ and no
	// commit is dispatched. Empty with no LakekeeperURL = OpenWriter fails.
	LocalDataDir string `yaml:"-"`

	// RunTokenPath is the filesystem path to the mounted run-token Secret.
	// When non-empty and the file exists, the gateway reads it at boot.
	// The file contains a single raw JWT string (the per-run token).
	// K8s controllers set this to /var/run/secrets/datuplet-runtoken/token.
	RunTokenPath string `yaml:"run_token_path,omitempty"`

	// PodAnnotationsPath is the filesystem path to the kubelet downward-API
	// projection of the pod's annotations. When non-empty, ServerV2 starts a
	// goroutine on boot that polls this file every CancelPollInterval and
	// triggers a graceful shutdown on `datuplet.io/cancel="true"`. This
	// short-circuits the ≤15-min STS-cred leak window after a cancel.
	// Empty path = no cancel watcher (Docker + non-K8s deployments).
	PodAnnotationsPath string `yaml:"pod_annotations_path,omitempty"`

	// CancelPollInterval overrides the default 5s poll cadence for the cancel
	// watcher. Zero means DefaultCancelPollInterval. Tests use a short value
	// (e.g. 50ms) to avoid slow test runs.
	CancelPollInterval time.Duration `yaml:"cancel_poll_interval,omitempty"`

	// LakekeeperURL is the base URL of the Iceberg REST catalog (lakekeeper).
	// When set, the gateway constructs a `pkg/datagateway/lakekeeper.Resolver`
	// at boot and routes writes through it for LoadOrCreate + vended-creds
	// rotation (the data plane loads tables for reads through it). Empty = tests only
	// (LocalDataDir for writes).
	LakekeeperURL string `yaml:"lakekeeper_url,omitempty"`

	// PipelineAPIJWKSURL is the JWKS endpoint URL pipeline-api serves
	// (e.g. http://pipeline-api.datuplet.svc.cluster.local:8081/api/v1/auth/jwks.json).
	// Required whenever LakekeeperURL is set (because the same condition that
	// triggers lakekeeper routing also requires a validated run-token).
	// The operator injects this into the DG sidecar's configMap;
	// tests + dev paths leave it empty.
	PipelineAPIJWKSURL string `yaml:"pipeline_api_jwks_url,omitempty"`

	// SecretsDir is the directory from which the gateway resolves $[name] references
	// in ComponentCfg at startup. One file per secret; file contents == value. When
	// empty, no resolution is attempted and any $[name] reference in ComponentCfg
	// causes NewServerV2 to fail.
	SecretsDir string `yaml:"secrets_dir,omitempty"`
}

// GetRunID returns the run ID.
func (c *Config) GetRunID() string {
	return c.RunID
}

// HTTPListenAddr is the HTTP data plane's listen address: HTTPAddr, else
// ":50052".
func (c *Config) HTTPListenAddr() string {
	if c.HTTPAddr == "" {
		return ":50052"
	}
	return c.HTTPAddr
}

// outputTable returns the output entry of the table (bucket, table), or nil.
// It matches both parts, so an entry never applies to a table of the same
// name in another bucket.
func (c *Config) outputTable(bucket, table string) *iospec.Output {
	for i := range c.Outputs {
		if b, t := c.Outputs[i].BucketAndTable(); t != "" && b == bucket && t == table {
			return &c.Outputs[i]
		}
	}
	return nil
}

// outputBucket returns the output entry that names the whole bucket, or nil.
func (c *Config) outputBucket(bucket string) *iospec.Output {
	for i := range c.Outputs {
		if c.Outputs[i].Bucket != "" && c.Outputs[i].Bucket == bucket {
			return &c.Outputs[i]
		}
	}
	return nil
}

// defaultBucket returns the only bucket entry of the outputs, which receives
// tables written without a bucket. It is empty if there is none or several.
func (c *Config) defaultBucket() string {
	bucket := ""
	for i := range c.Outputs {
		if !c.Outputs[i].IsBucket() {
			continue
		}
		if bucket != "" {
			return ""
		}
		bucket = c.Outputs[i].Bucket
	}
	return bucket
}

// ProcessorConfig defines a processor operation.
type ProcessorConfig struct {
	Type    string   `yaml:"type"`    // Processor type: "drop"
	Columns []string `yaml:"columns"` // For drop: columns to remove
}

// PreviewConfig marks a preview run and carries its per-table row cap.
type PreviewConfig struct {
	ID       string `yaml:"id"`
	RowLimit int64  `yaml:"row_limit"`
}
