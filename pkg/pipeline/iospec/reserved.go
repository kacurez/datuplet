package iospec

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// reservedColumnTypes and the reserved fields below are designed but not
// implemented. They are rejected as "not available yet"; the change that
// implements one removes it from here.
var reservedColumnTypes = map[string]bool{"date": true, "timestamp": true, "timestamptz": true}

const windowHint = `was removed; reading a time window (read.mode "window") is not available yet`

// fieldHints explains the fields that a type (outer key, the Go type name)
// does not have but that are reserved for it or belonged to the old shape.
var fieldHints = map[string]map[string]string{
	"GatewayConfig": {
		"bufferSize":   notAvailable,
		"rowGroupSize": notAvailable,
	},
	"Input": {
		"as":              "was replaced by alias",
		"logicalName":     "was replaced by alias",
		"since":           windowHint,
		"sinceDays":       windowHint,
		"sinceSnapshot":   windowHint,
		"timestampColumn": windowHint,
	},
	"Read": {
		"column":    notAvailable,
		"last":      notAvailable,
		"onRewrite": notAvailable,
	},
	"Output": {
		"clusterBy":       notAvailable,
		"as":              "was replaced by alias",
		"logicalName":     "was replaced by alias",
		"name":            "was replaced by table: <bucket>.<table>, or bucket: <name>",
		"writeMode":       "was replaced by write.mode (append or replace)",
		"partitionSpec":   "was replaced by partitionBy",
		"partitionFields": "was replaced by partitionBy",
	},
	"Write": {
		"key":      notAvailable,
		"strategy": notAvailable,
	},
	"PartitionField": {
		"source_column": "was replaced by column",
		"sourceColumn":  "was replaced by column",
	},
}

const notAvailable = "is not available yet"

func unknownFieldError(typeName, field string) string {
	if hint, ok := fieldHints[typeName][field]; ok {
		return fmt.Sprintf("%q %s", field, hint)
	}
	return fmt.Sprintf("unknown field %q", field)
}

var (
	yamlUnknownField = regexp.MustCompile(`field (.+) not found in type (?:\w+\.)?(\w+)`)
	yamlNotAList     = regexp.MustCompile(`cannot unmarshal !!map into \[\]iospec\.(Input|Output)`)
)

const entriesHint = "is a list of entries: `- table: <bucket>.<table>` or `- bucket: <name>`"

// explain rewrites the errors of a strict yaml.v3 decode in the document's
// terms instead of Go's.
func explain(err error) error {
	var te *yaml.TypeError
	if !errors.As(err, &te) {
		return err
	}
	msgs := make([]string, len(te.Errors))
	for i, msg := range te.Errors {
		if m := yamlUnknownField.FindStringSubmatchIndex(msg); m != nil {
			msg = msg[:m[0]] + unknownFieldError(msg[m[4]:m[5]], msg[m[2]:m[3]]) + msg[m[1]:]
		}
		if m := yamlNotAList.FindStringSubmatchIndex(msg); m != nil {
			msg = msg[:m[0]] + notAListError(msg[m[2]:m[3]]) + msg[m[1]:]
		}
		msgs[i] = msg
	}
	return errors.New(strings.Join(msgs, "; "))
}

func notAListError(typeName string) string {
	if typeName == "Input" {
		return "inputs " + entriesHint + "; inputs.tables and inputs.buckets were replaced by it"
	}
	return "outputs " + entriesHint + "; outputs.tables, outputs.buckets and outputs.defaultBucket were replaced by it, outputs.processors was removed"
}
