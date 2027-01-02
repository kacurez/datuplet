package v1

import (
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// PipelinePhase represents the phase of a Pipeline
type PipelinePhase string

const (
	// PipelinePhasePending indicates the pipeline is being validated
	PipelinePhasePending PipelinePhase = "Pending"
	// PipelinePhaseReady indicates the pipeline is valid and ready to run
	PipelinePhaseReady PipelinePhase = "Ready"
	// PipelinePhaseInvalid indicates the pipeline has validation errors
	PipelinePhaseInvalid PipelinePhase = "Invalid"
)

// PipelineSpec defines the desired state of Pipeline
type PipelineSpec struct {
	// Gateway configures the data gateway settings
	// +optional
	Gateway GatewaySpec `json:"gateway,omitempty"`

	// Stages defines the pipeline stages
	// +kubebuilder:validation:MinItems=1
	Stages []StageSpec `json:"stages"`
}

// GatewaySpec configures the data gateway sidecar
type GatewaySpec struct {
	// ChunkSize is the chunk size for component read/write operations
	// +kubebuilder:default=33554432
	// +optional
	ChunkSize int64 `json:"chunkSize,omitempty"`

	// TargetFileSize is the target Parquet file size before rotation
	// +kubebuilder:default=134217728
	// +optional
	TargetFileSize int64 `json:"targetFileSize,omitempty"`

	// BufferSize is the number of uncompressed bytes a table writer collects
	// before it writes them as row groups (default 64 MiB with clusterBy, no
	// limit without)
	// +kubebuilder:validation:Minimum=1048576
	// +kubebuilder:validation:Maximum=1073741824
	// +optional
	BufferSize int64 `json:"bufferSize,omitempty"`

	// RowGroupSize is the maximum number of rows of a Parquet row group
	// (default 229376)
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=1048576
	// +optional
	RowGroupSize int64 `json:"rowGroupSize,omitempty"`

	// UpsertMaxKeys is how many keys a run may write to a table with write.mode
	// upsert, which the gateway keeps in memory (default: the lower of what the
	// operator allows and MaxPendingDeleteKeys).
	// It can only lower what the operator of the gateway allows (2000000)
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100000000
	// +optional
	UpsertMaxKeys *int64 `json:"upsertMaxKeys,omitempty"`

	// MaxPendingDeleteKeys is how many equality deletes an upserted table may
	// have pending compaction. It can only lower what the operator of the
	// gateway allows (default 2000000)
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100000000
	// +optional
	MaxPendingDeleteKeys *int64 `json:"maxPendingDeleteKeys,omitempty"`
}

// StageSpec defines a pipeline stage
type StageSpec struct {
	// Name is the stage name
	Name string `json:"name"`

	// Components defines the components in this stage
	// +kubebuilder:validation:MinItems=1
	Components []ComponentSpec `json:"components"`
}

// ComponentSpec defines a pipeline component
type ComponentSpec struct {
	// Name is the component name
	Name string `json:"name"`

	// Component is the registry component name (ComponentDefinition.Name)
	// this instance runs. Resolved against the component registry at run
	// admission (RFC 026).
	Component string `json:"component"`

	// Version pins the registry version. Empty resolves to the component's
	// default version (its DefaultVersion, or the highest registered stable
	// semver).
	// +optional
	Version string `json:"version,omitempty"`

	// Config contains component-specific configuration as an arbitrary
	// structured object, validated against the component's registry
	// schema (RFC 026). Nested YAML is first-class.
	// +kubebuilder:pruning:PreserveUnknownFields
	// +optional
	Config apiextensionsv1.JSON `json:"config,omitempty"`

	// Inputs lists the tables and buckets the component reads
	// +optional
	Inputs []iospec.Input `json:"inputs,omitempty"`

	// Outputs lists the tables and buckets the component writes
	// +optional
	Outputs []iospec.Output `json:"outputs,omitempty"`

	// Resources defines resource requirements
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
}

// ConfigMap decodes Config into a generic map. Nil-safe: an unset
// config yields (nil, nil).
func (c *ComponentSpec) ConfigMap() (map[string]any, error) {
	if len(c.Config.Raw) == 0 {
		return nil, nil
	}
	var m map[string]any
	if err := json.Unmarshal(c.Config.Raw, &m); err != nil {
		return nil, fmt.Errorf("component %q config: %w", c.Name, err)
	}
	return m, nil
}

// PipelineStatus defines the observed state of Pipeline
type PipelineStatus struct {
	// Phase is the current phase of the Pipeline
	// +optional
	Phase PipelinePhase `json:"phase,omitempty"`

	// Message provides additional information about the current phase
	// +optional
	Message string `json:"message,omitempty"`

	// ObservedGeneration is the last generation observed by the controller
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions represent the latest available observations of the Pipeline's state
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// Pipeline is the Schema for the pipelines API
type Pipeline struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PipelineSpec   `json:"spec,omitempty"`
	Status PipelineStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PipelineList contains a list of Pipeline
type PipelineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Pipeline `json:"items"`
}

// DeepCopyInto writes a deep copy of the receiver into out
func (in *Pipeline) DeepCopyInto(out *Pipeline) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	in.Spec.DeepCopyInto(&out.Spec)
	in.Status.DeepCopyInto(&out.Status)
}

// DeepCopy creates a deep copy of Pipeline
func (in *Pipeline) DeepCopy() *Pipeline {
	if in == nil {
		return nil
	}
	out := new(Pipeline)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject returns a deep copy as runtime.Object
func (in *Pipeline) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto writes a deep copy of PipelineList into out
func (in *PipelineList) DeepCopyInto(out *PipelineList) {
	*out = *in
	out.TypeMeta = in.TypeMeta
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		in, out := &in.Items, &out.Items
		*out = make([]Pipeline, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a deep copy of PipelineList
func (in *PipelineList) DeepCopy() *PipelineList {
	if in == nil {
		return nil
	}
	out := new(PipelineList)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyObject returns a deep copy as runtime.Object
func (in *PipelineList) DeepCopyObject() runtime.Object {
	if c := in.DeepCopy(); c != nil {
		return c
	}
	return nil
}

// DeepCopyInto copies the receiver into out
func (in *GatewaySpec) DeepCopyInto(out *GatewaySpec) {
	*out = *in
	if in.UpsertMaxKeys != nil {
		out.UpsertMaxKeys = new(*in.UpsertMaxKeys)
	}
	if in.MaxPendingDeleteKeys != nil {
		out.MaxPendingDeleteKeys = new(*in.MaxPendingDeleteKeys)
	}
}

// DeepCopyInto for PipelineSpec
func (in *PipelineSpec) DeepCopyInto(out *PipelineSpec) {
	*out = *in
	in.Gateway.DeepCopyInto(&out.Gateway)
	if in.Stages != nil {
		in, out := &in.Stages, &out.Stages
		*out = make([]StageSpec, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopy creates a deep copy of PipelineSpec
func (in *PipelineSpec) DeepCopy() *PipelineSpec {
	if in == nil {
		return nil
	}
	out := new(PipelineSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto for StageSpec
func (in *StageSpec) DeepCopyInto(out *StageSpec) {
	*out = *in
	if in.Components != nil {
		in, out := &in.Components, &out.Components
		*out = make([]ComponentSpec, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}

// DeepCopyInto for ComponentSpec
func (in *ComponentSpec) DeepCopyInto(out *ComponentSpec) {
	*out = *in
	in.Config.DeepCopyInto(&out.Config)
	if in.Inputs != nil {
		in, out := &in.Inputs, &out.Inputs
		*out = make([]iospec.Input, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Outputs != nil {
		in, out := &in.Outputs, &out.Outputs
		*out = make([]iospec.Output, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
	if in.Resources != nil {
		in, out := &in.Resources, &out.Resources
		*out = new(corev1.ResourceRequirements)
		(*in).DeepCopyInto(*out)
	}
}

// DeepCopy for ComponentSpec
func (in *ComponentSpec) DeepCopy() *ComponentSpec {
	if in == nil {
		return nil
	}
	out := new(ComponentSpec)
	in.DeepCopyInto(out)
	return out
}

// DeepCopyInto for PipelineStatus
func (in *PipelineStatus) DeepCopyInto(out *PipelineStatus) {
	*out = *in
	if in.Conditions != nil {
		in, out := &in.Conditions, &out.Conditions
		*out = make([]metav1.Condition, len(*in))
		for i := range *in {
			(*in)[i].DeepCopyInto(&(*out)[i])
		}
	}
}
