package goplane

import (
	"context"
	"fmt"
	"hash/maphash"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"golang.org/x/sync/errgroup"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

const (
	keyBatchRows      = 64 << 10 // rows of a batch of a delete file
	deleteFileWriters = 8        // delete files written at a time
)

func invalidKey(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{datagateway.ErrInvalidKey}, args...)...)
}

// keySet is the datagateway.KeySet of one table: the keys of each partition as
// Arrow batches, and a 128-bit hash of every key to find a repeated one.
type keySet struct {
	plane  *Plane
	spec   datagateway.KeySetSpec
	ids    []int
	types  []iceberg.Type
	schema *arrow.Schema // the key columns in the table's types, with field ids

	mu    sync.Mutex
	seeds [2]maphash.Seed
	seen  map[[2]uint64]struct{}
	parts map[string]*partitionKeys // by tuple key
	order []*partitionKeys
}

// partitionKeys are the keys written to one partition.
type partitionKeys struct {
	tuple   map[int]any
	path    string // partition directory; "" for an unpartitioned spec
	batches []arrow.RecordBatch
	last    *array.RecordBuilder
	rows    int // of last
}

// OpenKeySet returns the empty key set of a table.
func (p *Plane) OpenKeySet(spec datagateway.KeySetSpec) (datagateway.KeySet, error) {
	if spec.TableSchema == nil {
		return nil, fmt.Errorf("goplane: upsert of %s without a table schema", spec.Table)
	}
	tableArrow, err := table.SchemaToArrowSchema(spec.TableSchema, nil, true, false)
	if err != nil {
		return nil, fmt.Errorf("goplane: arrow schema of %s: %w", spec.Table, err)
	}
	k := &keySet{plane: p, spec: spec, seen: map[[2]uint64]struct{}{}, parts: map[string]*partitionKeys{},
		seeds: [2]maphash.Seed{maphash.MakeSeed(), maphash.MakeSeed()}}
	var fields []arrow.Field
	for _, name := range spec.Key {
		i := slices.IndexFunc(spec.TableSchema.Fields(), func(f iceberg.NestedField) bool { return f.Name == name })
		if i < 0 {
			return nil, invalidKey("table %s has no column %q", spec.Table, name)
		}
		f := spec.TableSchema.Field(i)
		if !datagateway.KeyType(f.Type) {
			return nil, invalidKey("column %q of table %s has type %s, which cannot be in a key", name, spec.Table, f.Type)
		}
		k.ids, k.types = append(k.ids, f.ID), append(k.types, f.Type)
		fields = append(fields, tableArrow.Field(i))
	}
	k.schema = arrow.NewSchema(fields, nil)
	return k, nil
}

func (k *keySet) Len() int64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	return int64(len(k.seen))
}

// keyColumns feeds the rows of one writer to its key set.
type keyColumns struct {
	set  *keySet
	cols []int                                     // writer column of each key column
	from []func(arrow.Array, int) (any, error)     // reads the writer's type; nil if it is the table's
	conv []func(a arrow.Array, i int) (any, error) // reads the table's type
}

// newKeyColumns resolves the key against schema, the writer's, and returns the
// schema with the key columns in the table's types. iceberg-go compares the
// stored forms of a key, where an int 5 is not a long 5.
func newKeyColumns(set *keySet, schema *arrow.Schema) (*keyColumns, *arrow.Schema, error) {
	c := &keyColumns{set: set}
	fields := schema.Fields()
	for j, want := range set.schema.Fields() {
		idx := schema.FieldIndices(want.Name)
		if len(idx) == 0 {
			return nil, nil, invalidKey("the rows for table %s have no column %q, which is in the key", set.spec.Table, want.Name)
		}
		at := fields[idx[0]].Type
		var from func(arrow.Array, int) (any, error)
		if !arrow.TypeEqual(at, want.Type) {
			if from = converter(at, set.types[j]); from == nil {
				return nil, nil, invalidKey("column %q has Arrow type %s, which cannot be converted to the type %s of table %s", want.Name, at, set.types[j], set.spec.Table)
			}
		}
		fields[idx[0]].Type = want.Type
		c.cols = append(c.cols, idx[0])
		c.from = append(c.from, from)
		c.conv = append(c.conv, converter(want.Type, set.types[j]))
	}
	return c, arrow.NewSchema(fields, nil), nil
}

// normalize returns rec, whose schema becomes schema, with the key columns in
// the table's types. The caller releases it.
func (c *keyColumns) normalize(rec arrow.RecordBatch, schema *arrow.Schema) (arrow.RecordBatch, error) {
	cols := slices.Clone(rec.Columns())
	for j, from := range c.from {
		if from == nil {
			continue
		}
		in := rec.Column(c.cols[j])
		b := array.NewBuilder(memory.DefaultAllocator, c.set.schema.Field(j).Type)
		defer b.Release()
		b.Reserve(in.Len())
		for i := range in.Len() {
			if in.IsNull(i) {
				b.AppendNull()
				continue
			}
			v, err := from(in, i)
			if err != nil {
				return nil, invalidKey("table %s: column %q: %v", c.set.spec.Table, c.set.spec.Key[j], err)
			}
			appendKeyValue(b, v)
		}
		cols[c.cols[j]] = b.NewArray()
		defer cols[c.cols[j]].Release()
	}
	return array.NewRecordBatch(schema, cols, rec.NumRows()), nil
}

// appendKeyValue appends v, a value of converter, to the builder of the Arrow
// type that iceberg-go gives the column's Iceberg type.
func appendKeyValue(b array.Builder, v any) {
	switch b := b.(type) {
	case *array.Int32Builder:
		b.Append(v.(int32))
	case *array.Int64Builder:
		b.Append(v.(int64))
	case *array.StringBuilder:
		b.Append(v.(string))
	case *array.BooleanBuilder:
		b.Append(v.(bool))
	case *array.Date32Builder:
		b.Append(arrow.Date32(v.(iceberg.Date)))
	case *array.TimestampBuilder:
		b.Append(arrow.Timestamp(v.(iceberg.Timestamp)))
	default:
		panic(fmt.Sprintf("goplane: no key values of type %s", b.Type()))
	}
}

// add adds the keys of the rows g of rec, a normalized batch. A nil g is every
// row, of an unpartitioned table; part gives the directory of g's partition.
func (c *keyColumns) add(rec arrow.RecordBatch, g *rowGroup, part *partitioner) error {
	k := c.set
	k.mu.Lock()
	defer k.mu.Unlock()
	n := int(rec.NumRows())
	var tupleKey, path string
	var tuple map[int]any
	if g != nil {
		n, tupleKey, tuple, path = len(g.rows), g.key, g.tuple, part.path(g.tuple)
	}
	p := k.parts[tupleKey]
	if p == nil {
		p = &partitionKeys{tuple: tuple, path: path, last: array.NewRecordBuilder(memory.DefaultAllocator, k.schema)}
		k.parts[tupleKey] = p
		k.order = append(k.order, p)
	}
	vals := make([]any, len(c.cols))
	var key []byte
	for i := range n {
		row := i
		if g != nil {
			row = g.rows[i]
		}
		key = key[:0]
		for j, col := range c.cols {
			a := rec.Column(col)
			if a.IsNull(row) {
				return invalidKey("table %s: a row has no value in column %q, which is in the key", k.spec.Table, k.spec.Key[j])
			}
			v, err := c.conv[j](a, row)
			if err != nil {
				return invalidKey("table %s: column %q: %v", k.spec.Table, k.spec.Key[j], err)
			}
			vals[j], key = v, appendKey(key, v)
		}
		hash := [2]uint64{maphash.Bytes(k.seeds[0], key), maphash.Bytes(k.seeds[1], key)}
		if _, ok := k.seen[hash]; ok {
			return invalidKey("table %s: the key (%s) was written twice in this run; an upsert needs one row per key: keep the latest one", k.spec.Table, k.describe(vals))
		}
		if int64(len(k.seen)) >= k.spec.MaxKeys {
			return invalidKey("table %s: more than %d keys in one run (gateway.upsertMaxKeys), which are kept in memory; write smaller batches, or use write.strategy copy_on_write", k.spec.Table, k.spec.MaxKeys)
		}
		k.seen[hash] = struct{}{}
		for j, v := range vals {
			appendKeyValue(p.last.Field(j), v)
		}
		if p.rows++; p.rows == keyBatchRows {
			p.batches, p.rows = append(p.batches, p.last.NewRecordBatch()), 0
		}
	}
	return nil
}

func (k *keySet) describe(vals []any) string {
	parts := make([]string, len(vals))
	for j, v := range vals {
		s := fmt.Sprint(v)
		switch v := v.(type) {
		case string:
			if r := []rune(v); len(r) > 64 {
				v = string(r[:64]) + "..."
			}
			s = strconv.Quote(v)
		case iceberg.Date:
			s = v.ToTime().Format("2006-01-02")
		case iceberg.Timestamp:
			s = v.ToTime().Format("2006-01-02T15:04:05.000000")
		}
		parts[j] = k.spec.Key[j] + "=" + s
	}
	return strings.Join(parts, ", ")
}

func (k *keySet) WriteDeletes(ctx context.Context) ([]datagateway.WrittenFile, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	files := make([]datagateway.WrittenFile, len(k.order))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(deleteFileWriters)
	for i, p := range k.order {
		g.Go(func() (err error) {
			files[i], err = k.writeDeletes(ctx, i, p)
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("equality deletes of table %s: %w", k.spec.Table, err)
	}
	return files, nil
}

// writeDeletes writes the delete file of the i-th partition.
func (k *keySet) writeDeletes(ctx context.Context, i int, p *partitionKeys) (datagateway.WrittenFile, error) {
	var out datagateway.WrittenFile
	prefix := k.spec.DataPrefix
	if p.path != "" {
		prefix += p.path + "/"
	}
	name := fmt.Sprintf("%s-%05d", k.spec.FilePrefix, i)
	if err := checkKeyLength(prefix+name+"-00000.parquet", p.path); err != nil {
		return out, err
	}
	w, err := k.plane.OpenTableWriter(ctx, datagateway.WriterSpec{
		DataPrefix: prefix, FilePrefix: name, Creds: k.spec.Creds, Table: k.spec.Table,
		Schema: k.schema, TableSchema: k.spec.TableSchema, FieldIDs: true,
		TargetFileBytes: 1 << 60, // one file
	})
	if err != nil {
		return out, err
	}
	defer w.Abort()
	if p.rows > 0 {
		p.batches, p.rows = append(p.batches, p.last.NewRecordBatch()), 0
	}
	p.last.Release()
	for _, rec := range p.batches {
		if err := w.Write(ctx, rec); err != nil {
			return out, err
		}
		rec.Release()
	}
	p.batches = nil
	files, err := w.Close(ctx)
	if err != nil {
		return out, err
	}
	if len(files) != 1 {
		return out, fmt.Errorf("goplane: %d delete files for one partition", len(files))
	}
	out = files[0]
	if k.spec.PartitionSpec != nil {
		out.SpecID = k.spec.PartitionSpec.ID()
	}
	out.Partition, out.EqualityIDs = p.tuple, k.ids
	return out, nil
}

// withFieldIDs returns s, whose fields are top-level columns of sc, with the
// field ids of sc.
func withFieldIDs(s *arrow.Schema, sc *iceberg.Schema) (*arrow.Schema, error) {
	fields := stripFieldIDMetadata(s).Fields()
	for i, f := range fields {
		at := slices.IndexFunc(sc.Fields(), func(c iceberg.NestedField) bool { return c.Name == f.Name })
		if at < 0 {
			return nil, fmt.Errorf("goplane: the table has no column %q", f.Name)
		}
		fields[i].Metadata = arrow.NewMetadata(
			append(f.Metadata.Keys(), table.ArrowParquetFieldIDKey),
			append(f.Metadata.Values(), strconv.Itoa(sc.Field(at).ID)))
	}
	return arrow.NewSchema(fields, nil), nil
}
