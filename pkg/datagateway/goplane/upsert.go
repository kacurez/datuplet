package goplane

import (
	"bytes"
	"context"
	"encoding/binary"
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
	// maxKeyBytes bounds the memory of the keys that a table's writers hold
	// together: the chunks of encoded keys, and keyIndexBytes for each key in the
	// hash index.
	maxKeyBytes int64 = 512 << 20
	// keyIndexBytes is at least what keySet.seen takes per key: a measured 57
	// bytes where the map has just grown.
	keyIndexBytes = 64

	// A batch of a delete file ends at either, at most one key above the bytes:
	// the offsets of an Arrow string column are int32.
	keyBatchRows  = 64 << 10
	keyBatchBytes = 8 << 20

	deleteRowGroupBytes = 32 << 20 // uncompressed
	deleteFileWriters   = 8        // delete files written at a time

	// Powers of two. A key above ownKeyChunk has a chunk to itself, of whole
	// pages: in a shared one it could leave most of the chunk before it unused.
	minKeyChunk = 256
	maxKeyChunk = 1 << 20
	ownKeyChunk = maxKeyChunk / 4
	keyPage     = 8 << 10
)

func invalidKey(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{datagateway.ErrInvalidKey}, args...)...)
}

// keySet is the datagateway.KeySet of one table: the keys of each partition as
// appendKey encodes them, and where the key with a hash is, to find a repeated
// one.
type keySet struct {
	plane    *Plane
	spec     datagateway.KeySetSpec
	ids      []int
	types    []iceberg.Type
	schema   *arrow.Schema // the key columns in the table's types, with field ids
	hash     func([]byte) uint64
	maxBytes int64

	mu    sync.Mutex
	bytes int64             // allocated for the encoded keys
	seen  map[uint64]keyRef // by hash, or the next free number after it
	parts map[string]int    // index in order, by tuple key
	order []*partitionKeys
}

// keyRef is the place of a key: a partition, its chunk, and the offset there.
type keyRef struct{ part, chunk, off uint32 }

// partitionKeys are the keys written to one partition.
type partitionKeys struct {
	tuple  map[int]any
	path   string   // partition directory; "" for an unpartitioned spec
	chunks [][]byte // encoded keys, one after the other; no key spans two
	open   int      // the chunk that takes more keys, counted from 1; 0 is none
}

// chunkFor returns the size of the chunk that add allocates for a key of n
// bytes, 0 if the open one has room.
func (p *partitionKeys) chunkFor(n int) int {
	if n > ownKeyChunk {
		return (n + keyPage - 1) / keyPage * keyPage
	}
	size := minKeyChunk
	if p.open > 0 {
		open := p.chunks[p.open-1]
		if len(open)+n <= cap(open) {
			return 0
		}
		size = min(2*cap(open), maxKeyChunk)
	}
	for size < n {
		size *= 2
	}
	return size
}

// add stores key and returns its chunk and offset.
func (p *partitionKeys) add(key []byte) (chunk, off uint32) {
	at := p.open - 1
	if size := p.chunkFor(len(key)); size > 0 {
		at = len(p.chunks)
		p.chunks = append(p.chunks, make([]byte, 0, size))
		if len(key) <= ownKeyChunk {
			p.open = at + 1
		}
	}
	off = uint32(len(p.chunks[at]))
	p.chunks[at] = append(p.chunks[at], key...)
	return uint32(at), off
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
	seed := maphash.MakeSeed()
	k := &keySet{plane: p, spec: spec, seen: map[uint64]keyRef{}, parts: map[string]int{}, maxBytes: maxKeyBytes,
		hash: func(key []byte) uint64 { return maphash.Bytes(seed, key) }}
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
	at, ok := k.parts[tupleKey]
	if !ok {
		at = len(k.order)
		k.parts[tupleKey] = at
		k.order = append(k.order, &partitionKeys{tuple: tuple, path: path})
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
		h, found := k.find(key)
		if found {
			return invalidKey("table %s: the key (%s) was written twice in this run; an upsert needs one row per key: keep the latest one", k.spec.Table, k.describe(vals))
		}
		if int64(len(k.seen)) >= k.spec.MaxKeys {
			return invalidKey("table %s: more than %d keys in one run (gateway.upsertMaxKeys), which are kept in memory; %s", k.spec.Table, k.spec.MaxKeys, smallerRuns)
		}
		grown := k.bytes + int64(k.order[at].chunkFor(len(key)))
		if grown+int64(len(k.seen)+1)*keyIndexBytes > k.maxBytes {
			return invalidKey("table %s: the keys of one run take more than %g MiB with their index, the limit for what is kept in memory; %s, or use a shorter key", k.spec.Table, float64(k.maxBytes)/(1<<20), smallerRuns)
		}
		k.bytes = grown
		chunk, off := k.order[at].add(key)
		k.seen[h] = keyRef{uint32(at), chunk, off}
	}
	return nil
}

const smallerRuns = "split the rows into smaller runs, for example one per partition of the table"

// find reports whether the set has key, and else returns its place in seen. Keys
// with the same hash take the numbers after it.
func (k *keySet) find(key []byte) (h uint64, found bool) {
	for h = k.hash(key); ; h++ {
		ref, ok := k.seen[h]
		if !ok {
			return h, false
		}
		// The encoding of a key is never the start of another one's.
		if bytes.HasPrefix(k.order[ref.part].chunks[ref.chunk][ref.off:], key) {
			return h, true
		}
	}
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
	k.seen, k.parts, k.order = nil, nil, nil // the commit takes memory too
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
		DataPrefix: prefix, FilePrefix: name, Creds: k.spec.Creds, Table: k.spec.Table, BufferBytes: deleteRowGroupBytes,
		Schema: k.schema, TableSchema: k.spec.TableSchema, FieldIDs: true,
		TargetFileBytes: 1 << 60, // one file
	})
	if err != nil {
		return out, err
	}
	defer w.Abort()
	if err := k.batches(p, func(rec arrow.RecordBatch) error { return w.Write(ctx, rec) }); err != nil {
		return out, err
	}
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

// batches calls write with the keys of p, and frees them.
func (k *keySet) batches(p *partitionKeys, write func(arrow.RecordBatch) error) error {
	b := array.NewRecordBuilder(memory.DefaultAllocator, k.schema)
	defer b.Release()
	rows, size := 0, 0
	flush := func() error {
		if rows == 0 {
			return nil
		}
		rec := b.NewRecordBatch()
		defer rec.Release()
		rows, size = 0, 0
		return write(rec)
	}
	for i, keys := range p.chunks {
		for len(keys) > 0 {
			rest := keys
			for _, f := range b.Fields() {
				rest = appendEncodedKey(f, rest)
			}
			rows, size = rows+1, size+len(keys)-len(rest)
			keys = rest
			if rows == keyBatchRows || size >= keyBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		p.chunks[i] = nil
	}
	return flush()
}

// appendEncodedKey appends to b the first value of key, which appendKey made
// from a value of b's column, and returns the rest of key.
func appendEncodedKey(b array.Builder, key []byte) []byte {
	key = key[1:] // the type
	switch b := b.(type) {
	case *array.Int32Builder:
		b.Append(int32(binary.LittleEndian.Uint32(key)))
		return key[4:]
	case *array.Int64Builder:
		b.Append(int64(binary.LittleEndian.Uint64(key)))
		return key[8:]
	case *array.StringBuilder:
		n, at := binary.Uvarint(key)
		end := at + int(n)
		b.BinaryBuilder.Append(key[at:end])
		return key[end:]
	case *array.BooleanBuilder:
		b.Append(key[0] == 1)
		return key[1:]
	case *array.Date32Builder:
		b.Append(arrow.Date32(binary.LittleEndian.Uint32(key)))
		return key[4:]
	case *array.TimestampBuilder:
		b.Append(arrow.Timestamp(binary.LittleEndian.Uint64(key)))
		return key[8:]
	}
	panic(fmt.Sprintf("goplane: no key values of type %s", b.Type()))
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
