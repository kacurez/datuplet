// Package config provides types and parsing for pipeline YAML configuration.
package config

import (
	"encoding/json"
	"errors"
	"fmt"

	"gopkg.in/yaml.v3"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// Parse strict-decodes an envelope-free PipelineDoc (RFC 027 §3) from YAML.
// A legacy Kubernetes CR body (apiVersion/kind/metadata) is rejected with a
// pointed error; unknown fields are rejected naming the offending key, and so
// is a second YAML document. Schema, registry, secret-ref and resource
// validation live in pkg/pipeline/validate and run separately against the doc
// (RFC 027 §5.4) — Parse itself only decodes.
//
// Plain scalars follow YAML 1.2: yes, no, on and off are strings.
func Parse(data []byte) (*Pipeline, error) {
	var root yaml.Node
	if err := iospec.DecodeYAML(data, &root); err != nil {
		return nil, fmt.Errorf("parse pipeline doc: %w", err)
	}
	if len(root.Content) == 0 { // no document
		return &Pipeline{}, nil
	}
	if doc := root.Content[0]; doc.Kind == yaml.MappingNode {
		for i := 0; i < len(doc.Content); i += 2 {
			switch doc.Content[i].Value {
			case "apiVersion", "kind", "metadata":
				return nil, errors.New("legacy Kubernetes CR format — Datuplet pipelines are envelope-free now; see docs/pipeline-api.md")
			}
		}
	}

	// The strict decode only checks: a yaml.Node cannot be decoded strictly.
	if err := iospec.DecodeYAML(data, new(Pipeline)); err != nil {
		return nil, fmt.Errorf("parse pipeline doc: %w", err)
	}
	keepText(&root)
	var p Pipeline
	if err := root.Decode(&p); err != nil {
		return nil, fmt.Errorf("parse pipeline doc: %w", err)
	}
	for i := range p.Stages {
		for j := range p.Stages[i].Components {
			c := &p.Stages[i].Components[j]
			if c.Config == nil {
				continue
			}
			raw, err := json.Marshal(c.Config)
			if err != nil {
				return nil, fmt.Errorf("parse pipeline doc: stages[%d].components[%d].config: %w", i, j, err)
			}
			c.Config = nil
			if err := json.Unmarshal(raw, &c.Config); err != nil {
				return nil, fmt.Errorf("parse pipeline doc: stages[%d].components[%d].config: %w", i, j, err)
			}
		}
	}
	return &p, nil
}

// keepText makes the YAML scalars that JSON has no form for strings with
// their source text: timestamps, and mapping keys that are not strings.
func keepText(n *yaml.Node) {
	if n.Kind == yaml.ScalarNode && n.ShortTag() == "!!timestamp" {
		n.Tag = "!!str"
	}
	for i, c := range n.Content {
		if n.Kind == yaml.MappingNode && i%2 == 0 && c.Kind == yaml.ScalarNode {
			switch c.ShortTag() {
			case "!!int", "!!float", "!!bool":
				c.Tag = "!!str"
			}
		}
		keepText(c)
	}
}
