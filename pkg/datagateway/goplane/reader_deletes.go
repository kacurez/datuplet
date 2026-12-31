package goplane

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

const (
	// defaultDeletedKeyBytes is the memory the deleted keys of one read can
	// take: the 2 million of gateway.maxPendingDeleteKeys with keys of up to 78 bytes.
	defaultDeletedKeyBytes = 256 << 20
	// deletedKeyOverhead is what an entry of keyTable takes besides the key, as
	// measured: 37 to 55 bytes, the most just after the map has grown.
	deletedKeyOverhead = 56
)

// deletedKeys applies the equality deletes of one read. iceberg-go loads the
// delete files again for every data file; here each is loaded once, when the
// first data file it applies to is read, and kept for the others.
type deletedKeys struct {
	r      *reader
	budget int64

	mu     sync.RWMutex // read-locked while rows are looked up
	seqs   map[string]int64
	loaded map[string]*keyTable // by path
	tables map[string]*keyTable // by scope and key columns
	bytes  int64
}

// keyTable has the keys deleted in one scope (a partition, or the whole table)
// by one set of key columns.
type keyTable struct {
	ids  []int
	cols []int            // positions of ids in the table's schema
	last map[string]int64 // by encoded key, the sequence number of its last delete
}

// rowFilter drops the deleted rows of one data file: a delete applies to files
// with a lower sequence number.
type rowFilter struct {
	d      *deletedKeys
	seq    int64
	tables []*keyTable
}

// take loads the equality delete files of task that were not loaded before, and
// returns the filter that applies them, nil if there are none. It removes them
// from task: what it leaves there is for iceberg-go to apply.
func (d *deletedKeys) take(ctx context.Context, task *table.FileScanTask) (*rowFilter, error) {
	if len(task.EqualityDeleteFiles) == 0 || task.DataSequenceNumber == nil {
		return nil, nil
	}
	f := &rowFilter{d: d, seq: *task.DataSequenceNumber}
	var rest []iceberg.DataFile
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, df := range task.EqualityDeleteFiles {
		cols := d.keyColumns(df)
		if cols == nil {
			rest = append(rest, df)
			continue
		}
		t := d.loaded[df.FilePath()]
		if t == nil {
			var err error
			if t, err = d.load(ctx, df, cols); err != nil {
				return nil, fmt.Errorf("goplane: equality deletes of %s.%s: %w", d.r.spec.Namespace, d.r.spec.Table, err)
			}
			d.loaded[df.FilePath()] = t
		}
		if !slices.Contains(f.tables, t) {
			f.tables = append(f.tables, t)
		}
	}
	task.EqualityDeleteFiles = rest
	return f, nil
}

// keyColumns returns the positions of df's key columns in the table's schema,
// nil if df is not like the files a gateway writes.
func (d *deletedKeys) keyColumns(df iceberg.DataFile) []int {
	if df.FileFormat() != iceberg.ParquetFile || df.KeyMetadata() != nil {
		return nil
	}
	var cols []int
	for _, id := range df.EqualityFieldIDs() {
		i := slices.IndexFunc(d.r.tableSchema.Fields(), func(f iceberg.NestedField) bool { return f.ID == id })
		if i < 0 || !datagateway.KeyType(d.r.tableSchema.Field(i).Type) {
			return nil
		}
		cols = append(cols, i)
	}
	return cols
}

// load adds the keys of df to the table of its scope.
func (d *deletedKeys) load(ctx context.Context, df iceberg.DataFile, cols []int) (*keyTable, error) {
	if d.seqs == nil {
		seqs, err := d.r.deleteSequences(ctx)
		if err != nil {
			return nil, err
		}
		d.seqs = seqs
	}
	seq, ok := d.seqs[df.FilePath()]
	if !ok {
		return nil, fmt.Errorf("%s is not in the snapshot", df.FilePath())
	}
	scope, err := d.r.deleteScope(df)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprint(df.EqualityFieldIDs(), scope)
	t := d.tables[name]
	if t == nil {
		t = &keyTable{ids: df.EqualityFieldIDs(), cols: cols, last: map[string]int64{}}
		d.tables[name] = t
	}
	return t, d.r.readKeys(ctx, df.FilePath(), t.ids, func(key []arrow.Array, rows int) error {
		return d.add(t, key, rows, seq)
	})
}

// add adds the keys of a batch, deleted at seq, to t.
func (d *deletedKeys) add(t *keyTable, key []arrow.Array, rows int, seq int64) error {
	encode, err := keyEncoder(key)
	if err != nil {
		return err
	}
	var arena []byte // the keys that t does not have
	var ends []int
	for i := range rows {
		start := len(arena)
		arena = encode(arena, i)
		if last, ok := t.last[string(arena[start:])]; ok {
			t.last[string(arena[start:])] = max(last, seq)
			arena = arena[:start]
			continue
		}
		ends = append(ends, len(arena))
	}
	if d.bytes += int64(len(arena) + len(ends)*deletedKeyOverhead); d.bytes > d.budget {
		return fmt.Errorf("the deleted keys take more than %d MiB of memory: compact the table with the iceberg-maintenance component and read it again", d.budget>>20)
	}
	keys, start := string(arena), 0
	for _, end := range ends {
		t.last[keys[start:end]] = seq
		start = end
	}
	return nil
}

// apply returns the rows of rec, a batch under the table's schema, that are not
// deleted. It takes over the caller's reference to rec.
func (f *rowFilter) apply(ctx context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
	defer rec.Release()
	rows := int(rec.NumRows())
	keep := make([]bool, rows)
	for i := range keep {
		keep[i] = true
	}
	kept, buf := rows, []byte(nil)
	f.d.mu.RLock()
	defer f.d.mu.RUnlock()
	for _, t := range f.tables {
		key := make([]arrow.Array, len(t.cols))
		for j, c := range t.cols {
			key[j] = rec.Column(c)
		}
		encode, err := keyEncoder(key)
		if err != nil {
			return nil, err
		}
		for i := range keep {
			if !keep[i] {
				continue
			}
			buf = encode(buf[:0], i)
			if t.last[string(buf)] > f.seq {
				keep[i] = false
				kept--
			}
		}
	}
	if kept == rows {
		rec.Retain()
		return rec, nil
	}
	b := array.NewBooleanBuilder(compute.GetAllocator(ctx))
	defer b.Release()
	b.AppendValues(keep, nil)
	mask := b.NewBooleanArray()
	defer mask.Release()
	return compute.FilterRecordBatch(ctx, rec, mask, compute.DefaultFilterOptions())
}

// keyEncoder returns a func that appends row i of the columns key to a buffer.
// Two rows of columns with the same types are encoded alike only if all their
// values are equal; as Iceberg has it for deletes, a null equals a null.
func keyEncoder(key []arrow.Array) (func(b []byte, i int) []byte, error) {
	values := make([]func([]byte, int) []byte, len(key))
	for j, a := range key {
		switch a := a.(type) {
		case *array.Int32:
			values[j] = func(b []byte, i int) []byte { return binary.LittleEndian.AppendUint32(b, uint32(a.Value(i))) }
		case *array.Date32:
			values[j] = func(b []byte, i int) []byte { return binary.LittleEndian.AppendUint32(b, uint32(a.Value(i))) }
		case *array.Int64:
			values[j] = func(b []byte, i int) []byte { return binary.LittleEndian.AppendUint64(b, uint64(a.Value(i))) }
		case *array.Timestamp:
			values[j] = func(b []byte, i int) []byte { return binary.LittleEndian.AppendUint64(b, uint64(a.Value(i))) }
		case *array.String:
			values[j] = func(b []byte, i int) []byte {
				return append(binary.AppendUvarint(b, uint64(a.ValueLen(i))), a.Value(i)...)
			}
		case *array.Boolean:
			values[j] = func(b []byte, i int) []byte {
				if a.Value(i) {
					return append(b, 1)
				}
				return append(b, 0)
			}
		default:
			return nil, fmt.Errorf("no key values of type %s", a.DataType())
		}
	}
	return func(b []byte, i int) []byte {
		for j, a := range key {
			if a.IsNull(i) {
				b = append(b, 0)
				continue
			}
			b = values[j](append(b, 1), i)
		}
		return b
	}, nil
}

// deleteSequences returns the sequence numbers of the equality delete files of
// the snapshot, which scan tasks do not have.
func (r *reader) deleteSequences(ctx context.Context) (map[string]int64, error) {
	fsys, err := r.openIO(ctx, r.location)
	if err != nil {
		return nil, err
	}
	list, err := r.metadata.CurrentSnapshot().Manifests(fsys)
	if err != nil {
		return nil, fmt.Errorf("read the manifest list: %w", err)
	}
	seqs := map[string]int64{}
	for _, m := range list {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		for e, err := range m.Entries(fsys, true) {
			if err != nil {
				return nil, fmt.Errorf("read a manifest: %w", err)
			}
			if df := e.DataFile(); df.ContentType() == iceberg.EntryContentEqDeletes {
				seqs[df.FilePath()] = max(seqs[df.FilePath()], e.SequenceNum())
			}
		}
	}
	return seqs, nil
}

// deleteScope tells the partition that df applies to, "" for the whole table:
// deletes of a spec without partitioning apply to the files of every spec. Which
// data files are in the partition is iceberg-go's planning to say.
func (r *reader) deleteScope(df iceberg.DataFile) (string, error) {
	spec := r.metadata.PartitionSpecByID(int(df.SpecID()))
	if spec == nil {
		return "", fmt.Errorf("%s has the unknown partition spec id %d", df.FilePath(), df.SpecID())
	}
	if spec.IsUnpartitioned() {
		return "", nil
	}
	b, tuple := []byte(fmt.Sprint(spec.ID(), ":")), df.Partition()
	for _, f := range spec.Fields() {
		b = appendKey(b, tuple[f.FieldID])
	}
	return string(b), nil
}

// readKeys calls fn with the key columns ids of every batch of the delete file.
func (r *reader) readKeys(ctx context.Context, path string, ids []int, fn func(key []arrow.Array, rows int) error) error {
	fsys, err := r.openIO(ctx, path)
	if err != nil {
		return err
	}
	f, err := fsys.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	pr, err := file.NewParquetReader(f)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("footer of %s: %w", path, err)
	}
	defer pr.Close() // closes f
	fr, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{BatchSize: keyBatchRows}, memory.DefaultAllocator)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	sch, err := fr.Schema()
	if err != nil {
		return fmt.Errorf("arrow schema of %s: %w", path, err)
	}
	resolved, ok := icebergjob.ResolveFile(sch, r.tableSchema, r.nameMapping)
	if !ok {
		return fmt.Errorf("the columns of %s cannot be matched with the table's", path)
	}
	leaves, names := make([]int, len(ids)), make([]string, len(ids))
	for j, id := range ids {
		i := slices.IndexFunc(resolved.Fields(), func(f iceberg.NestedField) bool { return f.ID == id })
		if i < 0 {
			return fmt.Errorf("%s has no column with the field id %d of its key", path, id)
		}
		leaves[j], names[j] = fr.Manifest.Fields[i].ColIndex, sch.Field(i).Name
	}
	rr, err := fr.GetRecordReader(ctx, leaves, nil)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	defer rr.Release()
	for rr.Next() {
		rec := rr.RecordBatch()
		key := make([]arrow.Array, len(names))
		for j, name := range names {
			at := rec.Schema().FieldIndices(name)
			if len(at) != 1 {
				return fmt.Errorf("%s has %d columns %q", path, len(at), name)
			}
			key[j] = rec.Column(at[0])
		}
		if err := fn(key, int(rec.NumRows())); err != nil {
			return err
		}
	}
	if err := rr.Err(); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return ctx.Err()
}
