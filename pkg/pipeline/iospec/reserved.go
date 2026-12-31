package iospec

import (
	"fmt"
	"regexp"
)

// Names that are designed but not implemented. They are rejected as "not
// available yet"; the change that implements one removes it from here.
var (
	reservedFields = map[string]bool{
		"clusterBy": true, // output
		"column":    true, // read.column
		"last":      true, // read.last
		"onRewrite": true, // read.onRewrite
		"key":       true, // write.key
		"strategy":  true, // write.strategy
	}
	reservedColumnTypes = map[string]bool{"date": true, "timestamp": true, "timestamptz": true}
)

// unknownField matches the decode errors of ParseYAML and ParseJSON.
var unknownField = regexp.MustCompile(`field (\S+) not found in type|unknown field "([^"]*)"`)

func parseError(err error) error {
	for _, m := range unknownField.FindAllStringSubmatch(err.Error(), -1) {
		if name := m[1] + m[2]; reservedFields[name] {
			return fmt.Errorf("parse entries: %q is not available yet", name)
		}
	}
	return fmt.Errorf("parse entries: %w", err)
}
