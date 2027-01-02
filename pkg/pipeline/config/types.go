// Package config provides types and parsing for pipeline YAML configuration.
package config

import "github.com/datuplet/datuplet/pkg/pipeline/iospec"

// Pipeline is the envelope-free PipelineDoc (RFC 027 §3). Canonical as JSON;
// YAML is a human rendering. Field names are normative; the CRD uses the same
// ones, and inputs and outputs are the same iospec types in both.
type Pipeline struct {
	Name        string        `yaml:"name,omitempty" json:"name,omitempty"`
	Description string        `yaml:"description,omitempty" json:"description,omitempty"`
	Gateway     GatewayConfig `yaml:"gateway,omitempty" json:"gateway,omitempty"`
	Stages      []Stage       `yaml:"stages" json:"stages"`
}

// GatewayConfig holds data gateway settings.
type GatewayConfig struct {
	// ChunkSize is the default chunk size for component read/write operations.
	// Default: 32MB
	ChunkSize int64 `yaml:"chunkSize,omitempty" json:"chunkSize,omitempty"`

	// TargetFileSize is the target Parquet file size before rotation.
	// Default: 128MB
	TargetFileSize int64 `yaml:"targetFileSize,omitempty" json:"targetFileSize,omitempty"`

	// BufferSize is the number of uncompressed bytes a table writer collects
	// before it writes them as row groups; an output with clusterBy sorts them
	// together. Default: 64MB with clusterBy, no limit without.
	BufferSize int64 `yaml:"bufferSize,omitempty" json:"bufferSize,omitempty"`

	// RowGroupSize is the maximum number of rows of a Parquet row group.
	// Default: 229376
	RowGroupSize int64 `yaml:"rowGroupSize,omitempty" json:"rowGroupSize,omitempty"`

	// UpsertMaxKeys is how many keys a run may write to a table with write.mode
	// upsert, which the gateway keeps in memory.
	// Default: the lower of the most the operator of the gateway allows and
	// MaxPendingDeleteKeys.
	UpsertMaxKeys *int64 `yaml:"upsertMaxKeys,omitempty" json:"upsertMaxKeys,omitempty"`

	// MaxPendingDeleteKeys is how many equality deletes an upserted table may
	// have pending compaction.
	// Default, and most: what the operator of the gateway allows (2000000)
	MaxPendingDeleteKeys *int64 `yaml:"maxPendingDeleteKeys,omitempty" json:"maxPendingDeleteKeys,omitempty"`
}

// Stage represents a pipeline stage containing one or more components.
// Components within a stage run in parallel.
type Stage struct {
	Name       string      `yaml:"name" json:"name"`
	Components []Component `yaml:"components" json:"components"`
}

// Component defines a single pipeline component.
// Note: Type field is removed - component behavior is determined by inputs/outputs.
type Component struct {
	Name      string `yaml:"name" json:"name"`
	Component string `yaml:"component" json:"component"`
	Version   string `yaml:"version,omitempty" json:"version,omitempty"`
	// Image is the container image. On the K8s surface it is resolved from
	// the registry at admission and not carried here; retained for the
	// legacy local orchestrator path only.
	Image   string          `yaml:"image,omitempty" json:"image,omitempty"`
	Config  map[string]any  `yaml:"config,omitempty" json:"config,omitempty"`
	Inputs  []iospec.Input  `yaml:"inputs,omitempty" json:"inputs,omitempty"`
	Outputs []iospec.Output `yaml:"outputs,omitempty" json:"outputs,omitempty"`

	// Optional resource limits
	Resources *ResourceSpec `yaml:"resources,omitempty" json:"resources,omitempty"`
}

// ResourceSpec defines resource limits for a component.
type ResourceSpec struct {
	Memory string `yaml:"memory,omitempty" json:"memory,omitempty"`
	CPU    string `yaml:"cpu,omitempty" json:"cpu,omitempty"`
}

// Defaults
const (
	DefaultChunkSize      = 32 * 1024 * 1024  // 32MB - component chunk size
	DefaultTargetFileSize = 128 * 1024 * 1024 // 128MB - Parquet file rotation
)
