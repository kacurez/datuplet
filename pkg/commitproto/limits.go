package commitproto

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// Limits of a request. Validate and Decode enforce the counts, pipeline-api the
// body sizes. The results of MaxTables tables always fit MaxCompleteBytes, so an
// intent that was accepted can be completed. A gateway checks Validate and
// MaxPrepareBytes before it prepares.
const (
	MaxPrepareBytes  = 16 << 20
	MaxCompleteBytes = 1 << 20

	MaxTables          = 1000    // per intent
	MaxInputs          = 1000    // per intent
	MaxFiles           = 100_000 // per intent, over all tables
	MaxPartitionValues = 400_000 // per intent, over all files
	MaxKeyColumns      = 100_000 // per intent, over all tables
	MaxEqualityIDs     = 400_000 // per intent, over all files

	MaxPathBytes = 4096
	MaxNameBytes = 1024 // a key column, a partition type or a strategy

	// maxDepth bounds the nesting of a value that is kept as JSON, such as a
	// state, counted from the value itself: one that was accepted in a prepare is
	// accepted in every message that returns it. Nothing else nests freely.
	maxDepth = 200
)

// ErrTooLarge is wrapped by the errors of Decode and Validate about a count.
var ErrTooLarge = errors.New("too many entries")

// maxItems bounds, by element type, the elements of all JSON lists of a
// message together.
var maxItems = map[reflect.Type]int{
	reflect.TypeFor[TableIntent]():    MaxTables,
	reflect.TypeFor[TableResult]():    MaxTables,
	reflect.TypeFor[InputRange]():     MaxInputs,
	reflect.TypeFor[File]():           MaxFiles,
	reflect.TypeFor[PartitionValue](): MaxPartitionValues,
	reflect.TypeFor[string]():         MaxKeyColumns,
	reflect.TypeFor[int]():            MaxEqualityIDs,
}

var rawType = reflect.TypeFor[json.RawMessage]()

// scanner walks the tokens of a message before it is decoded. A short body can
// spell millions of entries that are large once decoded; the scanner keeps none
// of them. It also rejects the keys encoding/json accepts for a field without
// being its name, and repeated ones, which would escape the counts.
type scanner struct {
	dec    *json.Decoder
	counts map[reflect.Type]int
}

func scan(data []byte, v any) error {
	s := scanner{dec: json.NewDecoder(bytes.NewReader(data)), counts: map[reflect.Type]int{}}
	if err := s.value(reflect.TypeOf(v), 0); err != nil {
		return err
	}
	if _, err := s.dec.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return errors.New("unexpected data after the JSON value")
	}
	return nil
}

// value reads one value for the type t, nil for a value that is kept as it is
// or is part of one; depth is its level there.
func (s *scanner) value(t reflect.Type, depth int) error {
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == rawType {
		t = nil
	}
	below := 0 // the depth of the values in this one
	if t == nil {
		if depth > maxDepth {
			return fmt.Errorf("nested deeper than %d levels", maxDepth)
		}
		below = depth + 1
	}
	tok, err := s.dec.Token()
	if err != nil {
		return err
	}
	switch tok {
	case json.Delim('['):
		var elem reflect.Type
		if t != nil && t.Kind() == reflect.Slice {
			elem = t.Elem()
		}
		for s.dec.More() {
			if limit, ok := maxItems[elem]; ok {
				if s.counts[elem]++; s.counts[elem] > limit {
					return tooMany(elem, limit)
				}
			}
			if err := s.value(elem, below); err != nil {
				return err
			}
		}
	case json.Delim('{'):
		var seen map[string]bool
		if t != nil {
			seen = map[string]bool{}
		}
		for s.dec.More() {
			tok, err := s.dec.Token()
			if err != nil {
				return err
			}
			var field reflect.Type
			if t != nil {
				key, _ := tok.(string)
				if seen[key] {
					return fmt.Errorf("repeated field %q", key)
				}
				seen[key] = true
				if field, err = fieldType(t, key); err != nil {
					return err
				}
			}
			if err := s.value(field, below); err != nil {
				return err
			}
		}
		if err := checkRequired(t, seen); err != nil {
			return err
		}
	case nil:
		switch {
		case t == reflect.TypeFor[[]File]():
			return errors.New("null is not a list of files")
		case t != nil && (t.Kind() == reflect.Int || t.Kind() == reflect.Int64):
			return errors.New("null is not a number")
		}
		return nil
	default:
		return nil
	}
	_, err = s.dec.Token() // the closing delimiter
	return err
}

func fieldType(t reflect.Type, key string) (reflect.Type, error) {
	switch t.Kind() {
	case reflect.Map:
		return t.Elem(), nil
	case reflect.Struct:
		for i := range t.NumField() {
			if name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ","); name == key {
				return t.Field(i).Type, nil
			}
		}
	}
	return nil, fmt.Errorf("unknown field %q", key)
}

// checkRequired checks that the object of the struct t with the keys seen has
// the fields that are tagged as required.
func checkRequired(t reflect.Type, seen map[string]bool) error {
	if t == nil || t.Kind() != reflect.Struct {
		return nil
	}
	for i := range t.NumField() {
		tag := t.Field(i).Tag
		if name, _, _ := strings.Cut(tag.Get("json"), ","); tag.Get("required") != "" && !seen[name] {
			return fmt.Errorf("field %q is required", name)
		}
	}
	return nil
}

func tooMany(elem reflect.Type, limit int) error {
	what := map[reflect.Type]string{
		reflect.TypeFor[TableIntent]():    "tables",
		reflect.TypeFor[TableResult]():    "tables",
		reflect.TypeFor[InputRange]():     "inputs",
		reflect.TypeFor[File]():           "files",
		reflect.TypeFor[PartitionValue](): "partition values",
		reflect.TypeFor[string]():         "key columns",
		reflect.TypeFor[int]():            "equality ids",
	}[elem]
	return fmt.Errorf("%w: more than %d %s", ErrTooLarge, limit, what)
}

// checkDepth applies the nesting limit Decode applies to a value kept as JSON.
func checkDepth(what string, raw json.RawMessage) error {
	if bytes.Count(raw, []byte("["))+bytes.Count(raw, []byte("{")) <= maxDepth {
		return nil
	}
	s := scanner{dec: json.NewDecoder(bytes.NewReader(raw))}
	if err := s.value(nil, 0); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

// checkCounts applies the limits Decode applies.
func (in *Intent) checkCounts() error {
	counts := map[reflect.Type]int{
		reflect.TypeFor[TableIntent](): len(in.Tables),
		reflect.TypeFor[InputRange]():  len(in.Inputs),
	}
	for i := range in.Tables {
		counts[reflect.TypeFor[string]()] += len(in.Tables[i].Key)
		counts[reflect.TypeFor[File]()] += len(in.Tables[i].Files)
		for j := range in.Tables[i].Files {
			f := &in.Tables[i].Files[j]
			counts[reflect.TypeFor[PartitionValue]()] += len(f.Partition)
			counts[reflect.TypeFor[int]()] += len(f.EqualityIDs)
		}
	}
	for elem, n := range counts {
		if n > maxItems[elem] {
			return tooMany(elem, maxItems[elem])
		}
	}
	return nil
}

func (r *InputRange) validate() error {
	if r.Name == "" || r.Table == "" || r.TableUUID == uuid.Nil {
		return errors.New("name, table and table_uuid are required")
	}
	if r.ToSnapshotID == 0 && r.FromSnapshotID != 0 {
		return errors.New("to_snapshot_id is required with from_snapshot_id")
	}
	return checkNames(r.Table, r.Name)
}

// checkNames applies the rules of the pipeline document to a <bucket>.<table>
// and, unless it is empty, to the name a component sees it by.
func checkNames(table, name string) error {
	for _, f := range iospec.ValidateInputs("", []iospec.Input{{Table: table, Alias: name}}) {
		return errors.New(f.Message)
	}
	return nil
}

// checkText checks an identifier that has no pattern of its own.
func checkText(what, s string, limit int) error {
	switch {
	case len(s) > limit:
		return fmt.Errorf("%s: %d bytes, the limit is %d", what, len(s), limit)
	case !utf8.ValidString(s):
		return fmt.Errorf("%s: not valid UTF-8", what)
	case strings.ContainsFunc(s, unicode.IsControl):
		return fmt.Errorf("%s: %q has a control character", what, s)
	}
	return nil
}
