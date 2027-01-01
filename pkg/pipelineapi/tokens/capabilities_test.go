package tokens_test

import (
	"testing"

	"github.com/datuplet/datuplet/pkg/pipeline/config"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

// TestPipelineIntentFromPipeline pins the read/write classification used
// by run-trigger to choose between read-write and read-only FGA grants for
// the synthetic run user.
func TestPipelineIntentFromPipeline(t *testing.T) {
	tests := []struct {
		name     string
		pipeline *config.Pipeline
		want     tokens.PipelineIntent
	}{
		{
			name:     "nil pipeline → zero",
			pipeline: nil,
			want:     tokens.PipelineIntent{},
		},
		{
			name:     "empty pipeline → zero",
			pipeline: &config.Pipeline{},
			want:     tokens.PipelineIntent{},
		},
		{
			name: "table input + output → both",
			pipeline: &config.Pipeline{Stages: []config.Stage{{
				Components: []config.Component{{
					Inputs:  []iospec.Input{{Table: "raw.events"}},
					Outputs: []iospec.Output{{Table: "curated.summary"}},
				}},
			}}},
			want: tokens.PipelineIntent{HasReads: true, HasWrites: true},
		},
		{
			name: "bucket-only inputs count as reads",
			pipeline: &config.Pipeline{Stages: []config.Stage{{
				Components: []config.Component{{
					Inputs: []iospec.Input{{Bucket: "raw"}},
				}},
			}}},
			want: tokens.PipelineIntent{HasReads: true},
		},
		{
			name: "bucket-only outputs count as writes",
			pipeline: &config.Pipeline{Stages: []config.Stage{{
				Components: []config.Component{{
					Outputs: []iospec.Output{{Bucket: "raw"}},
				}},
			}}},
			want: tokens.PipelineIntent{HasWrites: true},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tokens.PipelineIntentFromPipeline(tc.pipeline)
			if got != tc.want {
				t.Errorf("intent: got=%+v want=%+v", got, tc.want)
			}
		})
	}
}
