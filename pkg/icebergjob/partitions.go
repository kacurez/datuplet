package icebergjob

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"

	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

// partitionKey encodes a partition tuple of a spec, so that two files are in
// the same partition when their keys are equal. Values are compared by kind,
// not by Go type: a manifest written by another engine can hold a day as a
// plain int, and a promoted int column yields long values. A null differs
// from every value.
func partitionKey(spec iceberg.PartitionSpec, tuple map[int]any) (string, error) {
	key := strconv.AppendInt(nil, int64(spec.ID()), 10)
	for _, f := range spec.Fields() {
		var err error
		if key, err = appendPartitionValue(append(key, '|'), tuple[f.FieldID]); err != nil {
			return "", fmt.Errorf("partition field %s: %w", f.Name, err)
		}
	}
	return string(key), nil
}

func appendPartitionValue(b []byte, v any) ([]byte, error) {
	integer := func(n int64) []byte { return strconv.AppendInt(append(b, 'i'), n, 10) }
	switch v := v.(type) {
	case nil:
		return append(b, 'n'), nil
	case bool:
		return strconv.AppendBool(append(b, 'b'), v), nil
	case int32:
		return integer(int64(v)), nil
	case int64:
		return integer(v), nil
	case iceberg.Date:
		return integer(int64(v)), nil
	case iceberg.Time:
		return integer(int64(v)), nil
	case iceberg.Timestamp:
		return integer(int64(v)), nil
	case iceberg.TimestampNano:
		return integer(int64(v)), nil
	case float32:
		return appendFloat(b, float64(v)), nil
	case float64:
		return appendFloat(b, v), nil
	case string:
		return append(append(strconv.AppendInt(append(b, 's'), int64(len(v)), 10), ':'), v...), nil
	case []byte:
		return hex.AppendEncode(append(b, 'x'), v), nil
	case uuid.UUID:
		return hex.AppendEncode(append(b, 'x'), v[:]), nil
	case iceberg.DecimalLiteral:
		return appendDecimal(b, iceberg.Decimal(v)), nil
	case iceberg.Decimal:
		return appendDecimal(b, v), nil
	}
	return nil, fmt.Errorf("unsupported partition value type %T", v)
}

// appendFloat encodes every NaN alike and keeps -0 apart from 0, as the
// gateway's writer does when it groups rows.
func appendFloat(b []byte, v float64) []byte {
	bits := math.Float64bits(v)
	if math.IsNaN(v) {
		bits = math.Float64bits(math.NaN())
	}
	return hex.AppendEncode(append(b, 'f'), binary.BigEndian.AppendUint64(nil, bits))
}

func appendDecimal(b []byte, v iceberg.Decimal) []byte {
	return append(append(strconv.AppendInt(append(b, 'd'), int64(v.Scale), 10), ':'), v.Val.BigInt().String()...)
}

// deleteFilePathID is the reserved field id of file_path in a position delete file.
const deleteFilePathID = 2147483546

// singleDataFile returns the path of the one data file a position delete file
// applies to: its referenced_data_file, or else its equal file_path bounds.
// It is empty for one that can apply to its whole partition and for an
// equality delete file. iceberg-go's scan planning uses the same rule and
// ignores the partition of a delete file that has such a path.
func singleDataFile(df iceberg.DataFile) string {
	if df.ContentType() != iceberg.EntryContentPosDeletes {
		return ""
	}
	if ref := df.ReferencedDataFile(); ref != nil && *ref != "" {
		return *ref
	}
	lower, upper := df.LowerBoundValues()[deleteFilePathID], df.UpperBoundValues()[deleteFilePathID]
	if !bytes.Equal(lower, upper) {
		return ""
	}
	return string(lower)
}

// filesOfPartitions selects from a table's live files those that
// REPLACE_PARTITIONS removes: the data files whose partition is in tuples, and
// the delete files that apply to them. A delete file of a single data file
// (singleDataFile) goes when that data file does, whatever partition it is
// tagged with; any other goes with its partition. One of an unpartitioned
// spec stays: it can apply to any partition.
//
// spec is the table's current spec. A data file of another spec is an error,
// because its partition cannot be compared.
func filesOfPartitions(spec iceberg.PartitionSpec, tuples []map[int]any, data, deletes []iceberg.DataFile) (oldData, oldDeletes []iceberg.DataFile, err error) {
	replaced := make(map[string]bool, len(tuples))
	for _, t := range tuples {
		key, err := partitionKey(spec, t)
		if err != nil {
			return nil, nil, err
		}
		replaced[key] = true
	}
	inReplaced := func(df iceberg.DataFile) (bool, error) {
		key, err := partitionKey(spec, df.Partition())
		if err != nil {
			return false, fmt.Errorf("file %s: %w", df.FilePath(), err)
		}
		return replaced[key], nil
	}

	removed := map[string]bool{}
	for _, df := range data {
		if int(df.SpecID()) != spec.ID() {
			return nil, nil, fmt.Errorf("table has files under an older partition spec (spec id %d, current %d); run a replace first", df.SpecID(), spec.ID())
		}
		ok, err := inReplaced(df)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			oldData = append(oldData, df)
			removed[df.FilePath()] = true
		}
	}
	for _, df := range deletes {
		path := singleDataFile(df)
		ok := removed[path]
		if path == "" && int(df.SpecID()) == spec.ID() {
			if ok, err = inReplaced(df); err != nil {
				return nil, nil, err
			}
		}
		if ok {
			oldDeletes = append(oldDeletes, df)
		}
	}
	return oldData, oldDeletes, nil
}
