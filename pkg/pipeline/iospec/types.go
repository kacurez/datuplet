// Package iospec defines the input and output entries of a component. The
// pipeline document, the Pipeline CRD and the gateway config share these
// types, so this package must not import any of them.
package iospec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// Read modes.
const (
	ReadModeAll    = "all"
	ReadModeWindow = "window"
	ReadModeNew    = "new"

	DefaultReadMode = ReadModeAll
)

// Values of read.onRewrite.
const (
	OnRewriteFail    = "fail"
	OnRewriteRebuild = "rebuild"

	DefaultOnRewrite = OnRewriteFail
)

// Write modes.
const (
	WriteModeAppend            = "append"
	WriteModeReplace           = "replace"
	WriteModeReplacePartitions = "replace_partitions"
	WriteModeUpsert            = "upsert"

	DefaultWriteMode = WriteModeReplace
)

// Strategies of write.mode upsert.
const (
	StrategyEqualityDelete = "equality_delete"
	StrategyCopyOnWrite    = "copy_on_write"

	DefaultStrategy = StrategyEqualityDelete
)

// TransformIdentity is the partition transform used when none is set.
const TransformIdentity = "identity"

// Input is one entry of a component's inputs. It names either a table or a
// whole bucket; Alias and Read belong to table entries.
type Input struct {
	Table  string `yaml:"table,omitempty" json:"table,omitempty"` // <bucket>.<table>
	Bucket string `yaml:"bucket,omitempty" json:"bucket,omitempty"`
	Alias  string `yaml:"alias,omitempty" json:"alias,omitempty"` // Name the component sees (default: table name)
	Read   *Read  `yaml:"read,omitempty" json:"read,omitempty"`
}

// Read says how much of an input is read.
type Read struct {
	Mode string `yaml:"mode,omitempty" json:"mode,omitempty"`

	// Column and Last belong to mode window: only rows whose Column is at or
	// after a cutoff are read. See Cutoff.
	Column string `yaml:"column,omitempty" json:"column,omitempty"`
	Last   string `yaml:"last,omitempty" json:"last,omitempty"` // whole days or hours: 7d, 36h

	// OnRewrite belongs to mode new: what happens when the rows added since the
	// last successful run cannot be told, because the table was rewritten.
	OnRewrite string `yaml:"onRewrite,omitempty" json:"onRewrite,omitempty"` // fail (default), rebuild
}

// Output is one entry of a component's outputs. It names either a table or a
// whole bucket (any table in it); Alias, PartitionBy and Columns belong to
// table entries.
type Output struct {
	Table       string           `yaml:"table,omitempty" json:"table,omitempty"` // <bucket>.<table>
	Bucket      string           `yaml:"bucket,omitempty" json:"bucket,omitempty"`
	Alias       string           `yaml:"alias,omitempty" json:"alias,omitempty"` // Name the component sees (default: table name)
	Write       *Write           `yaml:"write,omitempty" json:"write,omitempty"`
	PartitionBy []PartitionField `yaml:"partitionBy,omitempty" json:"partitionBy,omitempty"`
	ClusterBy   []string         `yaml:"clusterBy,omitempty" json:"clusterBy,omitempty"` // Columns of the sort order, ascending, nulls first

	// Columns is an optional explicit column mapping. When set, the producing
	// component writes exactly these columns; when absent, it infers them.
	Columns []Column `yaml:"columns,omitempty" json:"columns,omitempty"`
}

// Write says how an output is written.
type Write struct {
	Mode string `yaml:"mode,omitempty" json:"mode,omitempty"`

	// Key and Strategy belong to mode upsert: a row replaces the rows of the
	// table with the same values in the Key columns.
	Key      []string `yaml:"key,omitempty" json:"key,omitempty"`
	Strategy string   `yaml:"strategy,omitempty" json:"strategy,omitempty"` // equality_delete (default), copy_on_write
}

// PartitionField is one field of an output table's partition spec.
type PartitionField struct {
	Column    string `yaml:"column" json:"column"`
	Transform string `yaml:"transform,omitempty" json:"transform,omitempty"` // identity (default), year, month, day, hour, void, bucket[N], truncate[W]
}

// Column is one column of an explicit output column mapping.
type Column struct {
	Name string `yaml:"name" json:"name"`
	Type string `yaml:"type" json:"type"` // int, long, float, double, boolean, string, variant, date, timestamp, timestamptz
}

// IsBucket reports whether the entry names a whole bucket.
func (in *Input) IsBucket() bool { return in.Bucket != "" }

// BucketAndTable returns the bucket and table the entry names; table is empty
// for a bucket entry.
func (in *Input) BucketAndTable() (bucket, table string) {
	return bucketAndTable(in.Bucket, in.Table)
}

// Name returns the name the component sees: the alias, else the table name.
// It is empty for a bucket entry.
func (in *Input) Name() string { return effectiveName(in.Alias, in.Table) }

// ReadMode returns the read mode with the default applied.
func (in *Input) ReadMode() string {
	if !in.ModeExplicit() {
		return DefaultReadMode
	}
	return in.Read.Mode
}

// ModeExplicit reports whether the document set read.mode.
func (in *Input) ModeExplicit() bool { return in.Read != nil && in.Read.Mode != "" }

// OnRewrite returns read.onRewrite with the default applied.
func (in *Input) OnRewrite() string {
	if in.Read == nil || in.Read.OnRewrite == "" {
		return DefaultOnRewrite
	}
	return in.Read.OnRewrite
}

// IsBucket reports whether the entry names a whole bucket.
func (out *Output) IsBucket() bool { return out.Bucket != "" }

// BucketAndTable returns the bucket and table the entry names; table is empty
// for a bucket entry.
func (out *Output) BucketAndTable() (bucket, table string) {
	return bucketAndTable(out.Bucket, out.Table)
}

// Name returns the name the component sees: the alias, else the table name.
// It is empty for a bucket entry.
func (out *Output) Name() string { return effectiveName(out.Alias, out.Table) }

// WriteMode returns the write mode with the default applied.
func (out *Output) WriteMode() string {
	if !out.ModeExplicit() {
		return DefaultWriteMode
	}
	return out.Write.Mode
}

// ModeExplicit reports whether the document set write.mode. It serves the
// explicit-mode rule: a component that reads increments or stores state must
// set the mode on every output, because a defaulted replace would wipe what
// earlier increments wrote.
func (out *Output) ModeExplicit() bool { return out.Write != nil && out.Write.Mode != "" }

// Key returns the columns of write.key.
func (out *Output) Key() []string {
	if out.Write == nil {
		return nil
	}
	return out.Write.Key
}

// Strategy returns write.strategy with the default applied.
func (out *Output) Strategy() string {
	if out.Write == nil || out.Write.Strategy == "" {
		return DefaultStrategy
	}
	return out.Write.Strategy
}

// DeclaresPartitions reports whether partitionBy has a field that is not void:
// a table with void fields only is unpartitioned.
func (out *Output) DeclaresPartitions() bool {
	return slices.ContainsFunc(out.PartitionBy, func(f PartitionField) bool { return f.Transform != "void" })
}

// EffectiveTransform returns the transform with the default applied.
func (f PartitionField) EffectiveTransform() string {
	if f.Transform == "" {
		return TransformIdentity
	}
	return f.Transform
}

func bucketAndTable(bucket, ref string) (string, string) {
	if bucket != "" {
		return bucket, ""
	}
	b, t, _ := strings.Cut(ref, ".")
	return b, t
}

func effectiveName(alias, ref string) string {
	if alias != "" {
		return alias
	}
	_, t, _ := strings.Cut(ref, ".")
	return t
}

// DecodeYAML decodes the single YAML document in data into v, rejecting
// unknown fields and a second document. String fields keep their spelling
// (yes, off), and field names are case-sensitive. Empty data leaves v as is.
func DecodeYAML(data []byte, v any) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(v); errors.Is(err, io.EOF) {
		return nil
	} else if err != nil {
		return explain(err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the first YAML document")
	}
	return nil
}

// ParseYAML decodes a YAML list of entries as DecodeYAML does.
func ParseYAML[T Input | Output](data []byte) ([]T, error) {
	var entries []T
	if err := DecodeYAML(data, &entries); err != nil {
		return nil, fmt.Errorf("parse entries: %w", err)
	}
	return entries, nil
}

// ParseJSON decodes a JSON list of entries, rejecting unknown fields.
func ParseJSON[T Input | Output](data []byte) ([]T, error) {
	var entries []T
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("parse entries: %w", err)
	}
	if err := checkKeys(json.NewDecoder(bytes.NewReader(data)), reflect.TypeOf(entries)); err != nil {
		return nil, fmt.Errorf("parse entries: %w", err)
	}
	return entries, nil
}

// checkKeys rejects the object keys encoding/json lets through: repeated ones,
// and ones that are not the exact name of a field of t.
func checkKeys(dec *json.Decoder, t reflect.Type) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch tok {
	case json.Delim('['):
		var elem reflect.Type
		if t != nil && t.Kind() == reflect.Slice {
			elem = t.Elem()
		}
		for dec.More() {
			if err := checkKeys(dec, elem); err != nil {
				return err
			}
		}
	case json.Delim('{'):
		seen := make(map[string]bool)
		for dec.More() {
			tok, err := dec.Token()
			if err != nil {
				return err
			}
			key, _ := tok.(string)
			if seen[key] {
				return fmt.Errorf("duplicate key %q", key)
			}
			seen[key] = true
			field, ok := jsonField(t, key)
			if !ok {
				return errors.New(unknownFieldError(typeName(t), key))
			}
			if err := checkKeys(dec, field); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	_, err = dec.Token() // the closing delimiter
	return err
}

func typeName(t reflect.Type) string {
	if t == nil {
		return ""
	}
	return t.Name()
}

func jsonField(t reflect.Type, key string) (reflect.Type, bool) {
	if t == nil || t.Kind() != reflect.Struct {
		return nil, false
	}
	for i := range t.NumField() {
		f := t.Field(i)
		if name, _, _ := strings.Cut(f.Tag.Get("json"), ","); name == key {
			return f.Type, true
		}
	}
	return nil, false
}
