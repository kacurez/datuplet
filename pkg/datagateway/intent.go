package datagateway

import (
	"cmp"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/apache/iceberg-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// intentModes are the write modes of a commitproto.TableIntent.
var intentModes = map[icebergjob.WriteMode]string{
	icebergjob.WriteModeAppend:            iospec.WriteModeAppend,
	icebergjob.WriteModeFullLoad:          iospec.WriteModeReplace,
	icebergjob.WriteModeReplacePartitions: iospec.WriteModeReplacePartitions,
	icebergjob.WriteModeUpsert:            iospec.WriteModeUpsert,
}

// keyContents is the content of the key files of each strategy of an upsert.
var keyContents = map[string]string{
	iospec.StrategyEqualityDelete: commitproto.ContentEqualityDelete,
	iospec.StrategyCopyOnWrite:    commitproto.ContentKeys,
}

// intentTable starts the intent of a commit to ws's table, with the layout its
// files are written for.
func intentTable(t *outputTable, ws *writerState, layout *icebergjob.Layout) (commitproto.TableIntent, error) {
	in := commitproto.TableIntent{Namespace: t.bucket, Table: t.table, TableUUID: ws.tableUUID, Mode: intentModes[t.mode], Files: []commitproto.File{}}
	in.SchemaID = ws.schemaID()
	if t.mode == icebergjob.WriteModeUpsert {
		in.Key, in.Strategy = t.key, t.strategy
	}
	if layout == nil {
		return in, nil
	}
	in.DeclaresSpec, in.DeclaresOrder = layout.DeclaresSpec, layout.DeclaresOrder
	var err error
	if in.PartitionSpec, err = json.Marshal(layout.PartitionSpec); err != nil {
		return in, fmt.Errorf("partition spec: %w", err)
	}
	if in.SortOrder, err = json.Marshal(layout.SortOrder); err != nil {
		return in, fmt.Errorf("sort order: %w", err)
	}
	return in, nil
}

// intentFile records f, which was written for the table schema sc under spec.
// Both are nil without a catalog. A file with keys is recorded as an equality
// delete.
func intentFile(f WrittenFile, sc *iceberg.Schema, spec *iceberg.PartitionSpec) (commitproto.File, error) {
	out := commitproto.File{Path: f.Path, Content: commitproto.ContentData, SpecID: f.SpecID, SortOrderID: f.SortOrderID, Rows: f.Rows, Bytes: f.Bytes}
	if f.EqualityIDs != nil {
		out.Content, out.EqualityIDs = commitproto.ContentEqualityDelete, f.EqualityIDs
	}
	types := map[int]iceberg.Type{}
	if sc != nil && spec != nil {
		for _, field := range spec.Fields() {
			if src, ok := sc.FindFieldByID(field.SourceID()); ok {
				types[field.FieldID] = field.Transform.ResultType(src.Type)
			}
		}
	}
	for id, v := range f.Partition {
		pv, err := encodePartitionValue(v, types[id])
		if err != nil {
			return out, fmt.Errorf("partition field %d of %s: %w", id, f.Path, err)
		}
		pv.FieldID = id
		out.Partition = append(out.Partition, pv)
	}
	slices.SortFunc(out.Partition, func(a, b commitproto.PartitionValue) int { return cmp.Compare(a.FieldID, b.FieldID) })
	return out, nil
}

// recordSize adds up what the files written so far take in the session's intent,
// so that a write which pipeline-api would refuse at the Commit fails early. What
// else is in the intent is small, and not counted.
type recordSize struct {
	mu                   sync.Mutex
	files, values, bytes int
}

func (r *recordSize) add(f WrittenFile, sc *iceberg.Schema, spec *iceberg.PartitionSpec) error {
	file, err := intentFile(f, sc, spec)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(file)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.files++
	r.values += len(file.Partition)
	r.bytes += len(encoded) + 1
	over := func(what string, limit int) error {
		return status.Errorf(codes.FailedPrecondition, "the component writes too much for one commit: more than %d %s over all its tables; write fewer files or partitions in one run", limit, what)
	}
	switch {
	case r.files > commitproto.MaxFiles:
		return over("files", commitproto.MaxFiles)
	case r.values > commitproto.MaxPartitionValues:
		return over("partition values", commitproto.MaxPartitionValues)
	case r.bytes > commitproto.MaxPrepareBytes:
		return over("bytes of file names and partition values", commitproto.MaxPrepareBytes)
	}
	return nil
}

// commitJobs returns the commit of each table of p. The commit after a prepare
// and a recovery both make it from the stored intent alone.
func commitJobs(p *commitproto.PreparedIntent) ([]CommitJob, error) {
	jobs := make([]CommitJob, len(p.Intent.Tables))
	for i := range p.Intent.Tables {
		t := &p.Intent.Tables[i]
		job, err := commitJob(t)
		if err != nil {
			return nil, fmt.Errorf("table %s: %w", t.Name(), err)
		}
		job.Key = commitproto.CommitKey(p.IntentID, t.Name())
		jobs[i] = job
	}
	return jobs, nil
}

func commitJob(t *commitproto.TableIntent) (CommitJob, error) {
	job := CommitJob{Namespace: t.Namespace, Table: t.Table, TableUUID: t.TableUUID, SchemaID: t.SchemaID, Strategy: t.Strategy}
	for mode, name := range intentModes {
		if name == t.Mode {
			job.Mode = mode
		}
	}
	if job.Mode == "" {
		return job, fmt.Errorf("write mode %q is not supported", t.Mode)
	}
	if t.DeclaresSpec || t.DeclaresOrder {
		l := &icebergjob.Layout{DeclaresSpec: t.DeclaresSpec, DeclaresOrder: t.DeclaresOrder}
		if err := json.Unmarshal(t.PartitionSpec, &l.PartitionSpec); err != nil {
			return job, fmt.Errorf("partition spec: %w", err)
		}
		if err := json.Unmarshal(t.SortOrder, &l.SortOrder); err != nil {
			return job, fmt.Errorf("sort order: %w", err)
		}
		job.Partition = &icebergjob.PartitionedFiles{SpecID: l.PartitionSpec.ID(), Layout: l}
	}
	if len(t.Files) == 0 {
		return job, nil
	}
	upsert := job.Mode == icebergjob.WriteModeUpsert
	keys, ok := keyContents[t.Strategy]
	if upsert && !ok {
		return job, fmt.Errorf("write strategy %q is not supported", t.Strategy)
	}
	sorted := slices.ContainsFunc(t.Files, func(f commitproto.File) bool { return f.SortOrderID != 0 })
	perFile := job.Partition != nil || len(t.Files[0].Partition) > 0 || sorted || upsert
	if job.Partition == nil {
		job.Partition = &icebergjob.PartitionedFiles{SpecID: t.Files[0].SpecID}
	}
	for _, f := range t.Files {
		switch {
		case f.Content == commitproto.ContentData:
			job.Rows += f.Rows
		case !upsert || f.Content != keys:
			return job, fmt.Errorf("data file %s: content %q is not supported", f.Path, f.Content)
		}
		job.DataPaths = append(job.DataPaths, f.Path)
		if upsert {
			job.Partition.EqualityIDs = append(job.Partition.EqualityIDs, f.EqualityIDs)
		}
		if !perFile {
			continue
		}
		var tuple map[int]any
		for _, v := range f.Partition {
			value, err := decodePartitionValue(v)
			if err != nil {
				return job, fmt.Errorf("data file %s: partition field %d: %w", f.Path, v.FieldID, err)
			}
			if tuple == nil {
				tuple = map[int]any{}
			}
			tuple[v.FieldID] = value
		}
		job.Partition.Tuples = append(job.Partition.Tuples, tuple)
		if sorted {
			job.Partition.SortOrderIDs = append(job.Partition.SortOrderIDs, f.SortOrderID)
		}
	}
	return job, nil
}

const (
	timestampForm = "15:04:05.000000"
	utcOffset     = "+00:00"
)

// encodePartitionValue returns v, a value of the plane's partitioner, in
// Iceberg's JSON single-value form; a float that is not finite, which that form
// does not have, is "NaN", "Infinity" or "-Infinity". typ is the partition
// field's type, nil if it is not known.
func encodePartitionValue(v any, typ iceberg.Type) (commitproto.PartitionValue, error) {
	name := ""
	if typ != nil {
		name = typ.String()
	}
	var form any
	switch v := v.(type) {
	case nil:
	case int32:
		name, form = "int", v
	case int64:
		name, form = "long", v
	case float32:
		name, form = "float", v
		if s, ok := nonFinite(float64(v)); ok {
			form = s
		}
	case float64:
		name, form = "double", v
		if s, ok := nonFinite(v); ok {
			form = s
		}
	case bool:
		name, form = "boolean", v
	case string:
		if !utf8.ValidString(v) {
			return commitproto.PartitionValue{}, fmt.Errorf("the value %q is not valid UTF-8", v)
		}
		name, form = "string", v
	case []byte:
		if _, fixed := typ.(iceberg.FixedType); !fixed {
			name = "binary"
		}
		form = strings.ToUpper(hex.EncodeToString(v))
	case iceberg.Date:
		name, form = "date", v.ToTime().Format(time.DateOnly)
	case iceberg.Timestamp:
		s := v.ToTime().UTC().Format(time.DateOnly + "T" + timestampForm)
		if _, tz := typ.(iceberg.TimestampTzType); tz {
			s += utcOffset
		} else {
			name = "timestamp"
		}
		form = s
	default:
		return commitproto.PartitionValue{}, fmt.Errorf("unsupported value type %T", v)
	}
	raw, err := json.Marshal(form)
	return commitproto.PartitionValue{Type: name, Value: raw}, err
}

func nonFinite(f float64) (string, bool) {
	switch {
	case math.IsNaN(f):
		return "NaN", true
	case math.IsInf(f, 1):
		return "Infinity", true
	case math.IsInf(f, -1):
		return "-Infinity", true
	}
	return "", false
}

// decodePartitionValue is the reverse of encodePartitionValue.
func decodePartitionValue(p commitproto.PartitionValue) (any, error) {
	if len(p.Value) == 0 || string(p.Value) == "null" {
		return nil, nil
	}
	switch p.Type {
	case "int":
		return decodeAs[int32](p.Value)
	case "long":
		return decodeAs[int64](p.Value)
	case "float":
		f, err := decodeFloat(p.Value, 32)
		return float32(f), err
	case "double":
		return decodeFloat(p.Value, 64)
	case "boolean":
		return decodeAs[bool](p.Value)
	}
	var s string
	if err := json.Unmarshal(p.Value, &s); err != nil {
		return nil, err
	}
	switch {
	case p.Type == "string":
		return s, nil
	case p.Type == "binary" || strings.HasPrefix(p.Type, "fixed["):
		return hex.DecodeString(s)
	case p.Type == "date":
		t, err := parseDate(s)
		return iceberg.Date(t.Unix() / 86400), err
	case p.Type == "timestamp" || p.Type == "timestamptz":
		date, clock, _ := strings.Cut(strings.TrimSuffix(s, utcOffset), "T")
		day, err := parseDate(date)
		if err != nil {
			return nil, err
		}
		at, err := time.Parse(timestampForm, clock)
		if err != nil {
			return nil, err
		}
		midnight := time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, time.UTC)
		return iceberg.Timestamp(day.UnixMicro() + at.Sub(midnight).Microseconds()), nil
	}
	return nil, fmt.Errorf("unsupported type %q", p.Type)
}

func decodeAs[T any](raw json.RawMessage) (any, error) {
	var v T
	err := json.Unmarshal(raw, &v)
	return v, err
}

func decodeFloat(raw json.RawMessage, bits int) (float64, error) {
	return strconv.ParseFloat(strings.Trim(string(raw), `"`), bits)
}

// parseDate parses [-]YYYY-MM-DD. The year can have more than four digits,
// which time.Parse does not take: any int32 of days is a date.
func parseDate(s string) (time.Time, error) {
	digits, negative := strings.CutPrefix(s, "-")
	parts := strings.Split(digits, "-")
	if len(parts) != 3 {
		return time.Time{}, fmt.Errorf("invalid date %q", s)
	}
	var n [3]int
	var errs []error
	for i, part := range parts {
		v, err := strconv.Atoi(part)
		n[i], errs = v, append(errs, err)
	}
	if negative {
		n[0] = -n[0]
	}
	return time.Date(n[0], time.Month(n[1]), n[2], 0, 0, 0, 0, time.UTC), errors.Join(errs...)
}
