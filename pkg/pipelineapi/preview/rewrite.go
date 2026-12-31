// Package preview holds the pure pieces of pipeline preview mode.
package preview

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/pipeline/config"
)

const maxBucketLen = 63

// RewriteResult is a PipelineDoc rewritten onto per-preview scratch namespaces.
type RewriteResult struct {
	Doc        *config.Pipeline
	Namespaces []string          // scratch namespaces, sorted, unique
	Logical    map[string]string // scratch -> logical bucket
}

// ScratchBucket maps a logical bucket to its scratch namespace for a preview.
func ScratchBucket(previewID uuid.UUID, bucket string) string {
	s := "pv-" + previewID.String()[:8] + "-" + bucket
	if len(s) > maxBucketLen {
		s = s[:maxBucketLen]
	}
	return strings.TrimRight(s, "-")
}

// Rewrite deep-copies doc, drops stages after untilStage (when set) and maps
// every output bucket, plus inputs that read what an earlier component (of an
// earlier stage or, as the validator allows, of the same stage) produced, onto
// scratch namespaces. A table input is produced when an earlier output names
// that table or its whole bucket; a bucket input, when an earlier output is in
// the bucket. Table names are never touched.
func Rewrite(doc *config.Pipeline, previewID uuid.UUID, untilStage string) (*RewriteResult, error) {
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("copy pipeline: %w", err)
	}
	var out config.Pipeline
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("copy pipeline: %w", err)
	}

	if untilStage != "" {
		idx := -1
		for i := range out.Stages {
			if out.Stages[i].Name == untilStage {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nil, fmt.Errorf("until_stage %q is not a stage of this pipeline", untilStage)
		}
		out.Stages = out.Stages[:idx+1]
	}
	out.Name = "preview-" + previewID.String()[:8]

	logicalOf := map[string]string{} // scratch -> logical
	// toScratch rewrites the bucket an entry names, in its bucket or its
	// <bucket>.<table> field.
	toScratch := func(bucket, table *string) error {
		logical, name, isTable := *bucket, "", false
		if logical == "" {
			logical, name, isTable = strings.Cut(*table, ".")
		}
		s := ScratchBucket(previewID, logical)
		if prev, ok := logicalOf[s]; ok && prev != logical {
			return fmt.Errorf("buckets %q and %q both map to %q", prev, logical, s)
		}
		logicalOf[s] = logical
		if isTable {
			*table = s + "." + name
		} else {
			*bucket = s
		}
		return nil
	}

	// What earlier components produce, by logical name.
	producedTables := map[string]bool{}  // <bucket>.<table> of the table outputs
	producedBuckets := map[string]bool{} // whole-bucket outputs
	tableBuckets := map[string]bool{}    // buckets of the table outputs
	for i := range out.Stages {
		for j := range out.Stages[i].Components {
			c := &out.Stages[i].Components[j]
			for k := range c.Inputs {
				in := &c.Inputs[k]
				b, _ := in.BucketAndTable()
				if !producedBuckets[b] && !producedTables[in.Table] && !(in.IsBucket() && tableBuckets[b]) {
					continue
				}
				if err := toScratch(&in.Bucket, &in.Table); err != nil {
					return nil, err
				}
			}
			for k := range c.Outputs {
				o := &c.Outputs[k]
				if o.IsBucket() {
					producedBuckets[o.Bucket] = true
				} else {
					b, _ := o.BucketAndTable()
					producedTables[o.Table] = true
					tableBuckets[b] = true
				}
				if err := toScratch(&o.Bucket, &o.Table); err != nil {
					return nil, err
				}
			}
		}
	}

	ns := make([]string, 0, len(logicalOf))
	for s := range logicalOf {
		ns = append(ns, s)
	}
	sort.Strings(ns)
	return &RewriteResult{Doc: &out, Namespaces: ns, Logical: logicalOf}, nil
}
