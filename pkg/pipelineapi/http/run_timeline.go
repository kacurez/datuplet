package http

import (
	"encoding/json"
	"time"

	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/pipeline/config"
)

type timelineTable struct {
	Kind   string `json:"kind"` // "table" | "bucket"
	Bucket string `json:"bucket,omitempty"`
	Table  string `json:"table,omitempty"`
	Label  string `json:"label"`
}

type timelineStage struct {
	Name        string          `json:"name"`
	Phase       string          `json:"phase"`
	StartedAt   string          `json:"started_at,omitempty"`
	CompletedAt string          `json:"completed_at,omitempty"`
	DurationMS  *int64          `json:"duration_ms,omitempty"`
	Message     string          `json:"message,omitempty"`
	Imported    []timelineTable `json:"imported"`
	Exported    []timelineTable `json:"exported"`
}

// declaredTable is the timeline form of an input or output entry; table is
// empty for a bucket entry.
func declaredTable(bucket, table string) timelineTable {
	if table == "" {
		return timelineTable{Kind: "bucket", Bucket: bucket, Label: bucket}
	}
	return timelineTable{Kind: "table", Bucket: bucket, Table: table, Label: bucket + "." + table}
}

// buildTimeline reconstructs the per-stage timeline from the persisted
// StageStatuses JSON snapshot, annotating each stage with the imported/exported
// tables/buckets DECLARED in the (current) pipeline doc. A nil/empty/"null"/"[]"
// snapshot returns (nil, nil) — "no timeline recorded". A nil doc is non-fatal:
// stages render with empty imported/exported.
func buildTimeline(stageStatusesJSON []byte, doc *config.Pipeline) ([]timelineStage, error) {
	if len(stageStatusesJSON) == 0 || string(stageStatusesJSON) == "null" {
		return nil, nil
	}
	var statuses []datupletv1.StageStatus
	if err := json.Unmarshal(stageStatusesJSON, &statuses); err != nil {
		return nil, err
	}
	if len(statuses) == 0 {
		return nil, nil // JSON "[]" → no timeline recorded
	}

	imp := map[string][]timelineTable{}
	exp := map[string][]timelineTable{}
	if doc != nil {
		for i := range doc.Stages {
			st := &doc.Stages[i]
			for j := range st.Components {
				c := &st.Components[j]
				for k := range c.Inputs {
					imp[st.Name] = appendUniqTable(imp[st.Name], declaredTable(c.Inputs[k].BucketAndTable()))
				}
				for k := range c.Outputs {
					exp[st.Name] = appendUniqTable(exp[st.Name], declaredTable(c.Outputs[k].BucketAndTable()))
				}
			}
		}
	}

	out := make([]timelineStage, 0, len(statuses))
	for _, s := range statuses {
		ts := timelineStage{
			Name:     s.Name,
			Phase:    string(s.Phase),
			Message:  s.Message,
			Imported: imp[s.Name],
			Exported: exp[s.Name],
		}
		if ts.Imported == nil {
			ts.Imported = []timelineTable{}
		}
		if ts.Exported == nil {
			ts.Exported = []timelineTable{}
		}
		if s.StartTime != nil {
			ts.StartedAt = s.StartTime.Time.UTC().Format(time.RFC3339)
		}
		if s.CompletionTime != nil {
			ts.CompletedAt = s.CompletionTime.Time.UTC().Format(time.RFC3339)
		}
		if s.StartTime != nil && s.CompletionTime != nil {
			ms := s.CompletionTime.Time.Sub(s.StartTime.Time).Milliseconds()
			ts.DurationMS = &ms
		}
		out = append(out, ts)
	}
	return out, nil
}

func appendUniqTable(xs []timelineTable, x timelineTable) []timelineTable {
	for _, e := range xs {
		if e.Kind == x.Kind && e.Bucket == x.Bucket && e.Table == x.Table {
			return xs
		}
	}
	return append(xs, x)
}
