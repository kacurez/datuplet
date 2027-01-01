package icebergjob

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

// DeletedKeyBytes is the most memory that a deleted key takes in a DeletedKeys,
// so that the number of records of the delete files, which is in the manifests,
// says whether a table can be read. A key of up to 31 bytes is held as it is
// encoded, a longer one as its SHA-256 digest; the rest is for the map and the
// allocation: at most 63 bytes as measured, just after the map has grown.
const (
	DeletedKeyBytes     = sha256.Size + deletedKeyMapBytes
	deletedKeyMapBytes  = 64
	deletedKeyBatchRows = 1024
	// deletedKeyReadBytes is how much of a column chunk is read ahead: each read
	// is a request to the storage.
	deletedKeyReadBytes = 1 << 20
)

// DeletedKeys applies the equality deletes of one snapshot to its data files.
// iceberg-go loads the delete files again for every scan of a data file; here
// each is loaded once, when the first data file it applies to is read, and kept
// for the others.
type DeletedKeys struct {
	metadata icebergtable.Metadata
	schema   *iceberg.Schema
	mapping  iceberg.NameMapping
	open     func(ctx context.Context) (iceio.IO, error)
	budget   int64
	full     error // over budget: what to do about it

	mu     sync.RWMutex // read-locked while rows are looked up
	seqs   map[string]int64
	loaded map[string]*keyTable // by path
	tables map[string]*keyTable // by scope and key columns
	bytes  int64
}

// NewDeletedKeys returns the deletes of tbl's current snapshot. They fail to load
// once they take more than budget bytes; 0 is no limit. The files are read through
// tbl's IO.
func NewDeletedKeys(tbl *icebergtable.Table, budget int64) *DeletedKeys {
	return &DeletedKeys{metadata: tbl.Metadata(), schema: tbl.Schema(), mapping: tbl.NameMapping(), open: tbl.FS, budget: budget, full: errReadBudget,
		loaded: map[string]*keyTable{}, tables: map[string]*keyTable{}}
}

var errReadBudget = errors.New("compact the table with the iceberg-maintenance component and read it again")

// Bytes returns the memory that the loaded keys take.
func (d *DeletedKeys) Bytes() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.bytes
}

// keyTable has the keys deleted in one scope (a partition, or the whole table)
// by one set of key columns.
type keyTable struct {
	ids  []int
	cols []int            // positions of ids in the table's schema
	last map[string]int64 // by stored key, the sequence number of its last delete

	bytes int64 // its part of DeletedKeys.bytes
}

// RowFilter drops the deleted rows of one data file: a delete applies to files
// with a lower sequence number.
type RowFilter struct {
	d      *DeletedKeys
	seq    int64
	tables []*keyTable
}

// Take loads the equality delete files of task that were not loaded before, and
// returns the filter that applies them, nil if there are none. It removes them
// from task: what it leaves there is for iceberg-go to apply. The caller has
// checked the files with CheckKeyTypes.
func (d *DeletedKeys) Take(ctx context.Context, task *icebergtable.FileScanTask) (*RowFilter, error) {
	if len(task.EqualityDeleteFiles) == 0 || task.DataSequenceNumber == nil {
		return nil, nil
	}
	f := &RowFilter{d: d, seq: *task.DataSequenceNumber}
	var rest []iceberg.DataFile
	var fsys iceio.IO // one for all: each can be a client with its own connections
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
			if fsys == nil {
				if fsys, err = d.open(ctx); err != nil {
					return nil, fmt.Errorf("equality deletes: %w", err)
				}
			}
			if t, err = d.load(ctx, fsys, df, cols); err != nil {
				return nil, fmt.Errorf("equality deletes: %w", err)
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
func (d *DeletedKeys) keyColumns(df iceberg.DataFile) []int {
	if df.FileFormat() != iceberg.ParquetFile || df.KeyMetadata() != nil {
		return nil
	}
	var cols []int
	for _, id := range df.EqualityFieldIDs() {
		i := slices.IndexFunc(d.schema.Fields(), func(f iceberg.NestedField) bool { return f.ID == id })
		if i < 0 || !KeyType(d.schema.Field(i).Type) {
			return nil
		}
		cols = append(cols, i)
	}
	return cols
}

// KeyType reports whether a column of type t can be in the key of an upsert.
// Equality of floats is not that of their values, and the rest has no use as a
// key.
func KeyType(t iceberg.Type) bool {
	switch t.(type) {
	case iceberg.Int32Type, iceberg.Int64Type, iceberg.StringType, iceberg.BooleanType,
		iceberg.DateType, iceberg.TimestampType, iceberg.TimestampTzType:
		return true
	}
	return false
}

// load adds the keys of df to the table of its scope.
func (d *DeletedKeys) load(ctx context.Context, fsys iceio.IO, df iceberg.DataFile, cols []int) (*keyTable, error) {
	if d.seqs == nil {
		seqs, err := d.sequences(fsys)
		if err != nil {
			return nil, err
		}
		d.seqs = seqs
	}
	seq, ok := d.seqs[df.FilePath()]
	if !ok {
		return nil, fmt.Errorf("%s is not in the snapshot", df.FilePath())
	}
	name, err := d.tableName(df)
	if err != nil {
		return nil, err
	}
	t := d.tables[name]
	if t == nil {
		t = &keyTable{ids: df.EqualityFieldIDs(), cols: cols, last: map[string]int64{}}
		d.tables[name] = t
	}
	if err := d.readKeys(ctx, fsys, df.FilePath(), t.ids, func(key []byte) error { return d.add(t, storedKey(key), seq) }); err != nil {
		return nil, fmt.Errorf("read %s: %w", df.FilePath(), err)
	}
	return t, nil
}

// add adds a stored key, deleted at seq, to t.
func (d *DeletedKeys) add(t *keyTable, key []byte, seq int64) error {
	if last, ok := t.last[string(key)]; ok {
		if seq > last {
			t.last[string(key)] = seq
		}
		return nil
	}
	size := int64(len(key)) + deletedKeyMapBytes
	d.bytes += size
	t.bytes += size
	if d.budget > 0 && d.bytes > d.budget {
		return fmt.Errorf("the deleted keys take more than %d MiB of memory: %w", d.budget>>20, d.full)
	}
	t.last[string(key)] = seq
	return nil
}

// tableName names the keyTable that the keys of df go to.
func (d *DeletedKeys) tableName(df iceberg.DataFile) (string, error) {
	scope, err := d.scope(df)
	return fmt.Sprint(df.EqualityFieldIDs(), scope), err
}

// release frees the keyTables with these names. No filter of theirs may be used
// any more; a later Take loads their files again.
func (d *DeletedKeys) release(names []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, name := range names {
		t := d.tables[name]
		if t == nil {
			continue
		}
		d.bytes -= t.bytes
		delete(d.tables, name)
		maps.DeleteFunc(d.loaded, func(_ string, of *keyTable) bool { return of == t })
	}
}

// storedKey turns an encoded key into what a keyTable has for it. The lengths
// tell the two forms apart.
func storedKey(b []byte) []byte {
	if len(b) < sha256.Size {
		return b
	}
	sum := sha256.Sum256(b)
	return append(b[:0], sum[:]...)
}

// FilterOf returns a filter that drops every row with one of the keys of files,
// which are like equality delete files by the same columns, whichever file the row
// is in. The keys count against no budget. visit gets each key as it is encoded,
// with the position in files of the one it is from; it may not keep it.
func (d *DeletedKeys) FilterOf(ctx context.Context, files []iceberg.DataFile, visit func(file int, key []byte) error) (*RowFilter, error) {
	if len(files) == 0 {
		return nil, errors.New("no key files")
	}
	t := &keyTable{ids: files[0].EqualityFieldIDs(), cols: d.keyColumns(files[0]), last: map[string]int64{}}
	if len(t.cols) == 0 {
		return nil, fmt.Errorf("the columns %v cannot be a key", t.ids)
	}
	fsys, err := d.open(ctx)
	if err != nil {
		return nil, err
	}
	keys := &DeletedKeys{}
	for i, df := range files {
		if err := d.readKeys(ctx, fsys, df.FilePath(), t.ids, func(key []byte) error {
			if err := visit(i, key); err != nil {
				return err
			}
			return keys.add(t, storedKey(key), 1) // above the filter's
		}); err != nil {
			return nil, fmt.Errorf("read %s: %w", df.FilePath(), err)
		}
	}
	return &RowFilter{d: keys, tables: []*keyTable{t}}, nil
}

// Key returns the field ids of the key columns of a filter of FilterOf, and their
// positions in the table's schema.
func (f *RowFilter) Key() (ids, cols []int) { return f.tables[0].ids, f.tables[0].cols }

// MatchesAny reports whether one of the rows of key, the key columns of a filter
// of FilterOf, has one of its keys.
func (f *RowFilter) MatchesAny(key []arrow.Array, rows int) (bool, error) {
	encode, err := keyEncoder(key)
	if err != nil {
		return false, err
	}
	var buf []byte
	for i := range rows {
		buf = storedKey(encode(buf[:0], i))
		if _, ok := f.tables[0].last[string(buf)]; ok {
			return true, nil
		}
	}
	return false, nil
}

// DecodeKeyValue returns the first value of an encoded key, of a column of type
// typ, and the rest of the key. n has any value but a string, which s aliases.
func DecodeKeyValue(typ iceberg.Type, key []byte) (n int64, s, rest []byte, err error) {
	short := errors.New("a key ends too early")
	if len(key) == 0 {
		return 0, nil, nil, short
	}
	if key[0] == 0 {
		return 0, nil, nil, errors.New("a key has a null")
	}
	key = key[1:]
	size := 8
	switch typ.(type) {
	case iceberg.StringType:
		l, at := binary.Uvarint(key)
		if at <= 0 || uint64(len(key)-at) < l {
			return 0, nil, nil, short
		}
		end := at + int(l)
		return 0, key[at:end], key[end:], nil
	case iceberg.BooleanType:
		size = 1
	case iceberg.Int32Type, iceberg.DateType:
		size = 4
	}
	if len(key) < size {
		return 0, nil, nil, short
	}
	switch size {
	case 1:
		n = int64(key[0])
	case 4:
		n = int64(int32(binary.LittleEndian.Uint32(key)))
	default:
		n = int64(binary.LittleEndian.Uint64(key))
	}
	return n, nil, key[size:], nil
}

// Apply returns the rows of rec, a batch under the table's schema, that are not
// deleted. It takes over the caller's reference to rec.
func (f *RowFilter) Apply(ctx context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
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
			buf = storedKey(encode(buf[:0], i))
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
			values[j] = func(b []byte, i int) []byte { return appendString(b, a.Value(i)) }
		case *array.Boolean:
			values[j] = func(b []byte, i int) []byte { return appendBool(b, a.Value(i)) }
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

// sequences returns the sequence numbers of the equality delete files of the
// snapshot, which scan tasks do not have.
func (d *DeletedKeys) sequences(fsys iceio.IO) (map[string]int64, error) {
	list, err := d.metadata.CurrentSnapshot().Manifests(fsys)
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

// scope tells the partition that df applies to, "" for the whole table: deletes
// of a spec without partitioning apply to the files of every spec. Which data
// files are in the partition is iceberg-go's planning to say.
func (d *DeletedKeys) scope(df iceberg.DataFile) (string, error) {
	spec := d.metadata.PartitionSpecByID(int(df.SpecID()))
	if spec == nil {
		return "", fmt.Errorf("%s has the unknown partition spec id %d", df.FilePath(), df.SpecID())
	}
	if spec.IsUnpartitioned() {
		return "", nil
	}
	return partitionKey(*spec, df.Partition())
}

// readKeys calls fn with the encoded key of every row of a delete file, by the
// columns ids. It holds a page of each column at a time and no copy of the
// values, which can be long.
func (d *DeletedKeys) readKeys(ctx context.Context, fsys iceio.IO, path string, ids []int, fn func(key []byte) error) error {
	f, err := fsys.Open(path)
	if err != nil {
		return err
	}
	// Without a stream arrow-go reads the whole column chunk before the first key.
	props := parquet.NewReaderProperties(nil)
	props.BufferedStreamEnabled, props.BufferSize = true, deletedKeyReadBytes
	if st, err := f.Stat(); err == nil {
		props.BufferSize = min(props.BufferSize, max(st.Size(), 4<<10))
	}
	pr, err := file.NewParquetReader(f, file.WithReadProps(props))
	if err != nil {
		_ = f.Close()
		return err
	}
	defer pr.Close() // closes f
	sch, err := pqarrow.FromParquet(pr.MetaData().Schema, &pqarrow.ArrowReadProperties{}, pr.MetaData().KeyValueMetadata())
	if err != nil {
		return err
	}
	resolved, ok := ResolveFile(sch, d.schema, d.mapping)
	if !ok {
		return errors.New("the columns cannot be matched with the table's")
	}
	leaves := make([]int, len(ids))
	for j, id := range ids {
		i := slices.IndexFunc(resolved.Fields(), func(f iceberg.NestedField) bool { return f.ID == id })
		if i < 0 {
			return fmt.Errorf("no column with the field id %d of the key", id)
		}
		root := pr.MetaData().Schema.Root().Field(i)
		if leaves[j] = pr.MetaData().Schema.ColumnIndexByNode(root); leaves[j] < 0 {
			return fmt.Errorf("the key column %q is not of a primitive type", root.Name())
		}
	}
	var key []byte
	for g := range pr.NumRowGroups() {
		rg := pr.RowGroup(g)
		cols := make([]func([]byte) ([]byte, error), len(leaves))
		for j, leaf := range leaves {
			c, err := rg.Column(leaf)
			if err != nil {
				return err
			}
			if cols[j], err = columnEncoder(c); err != nil {
				return err
			}
		}
		for row := range rg.NumRows() {
			if row%deletedKeyBatchRows == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			key = key[:0]
			for _, next := range cols {
				if key, err = next(key); err != nil {
					return err
				}
			}
			if err := fn(key); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// columnEncoder returns a func that appends the next value of a column chunk to a
// buffer, as keyEncoder does.
func columnEncoder(c file.ColumnChunkReader) (func(b []byte) ([]byte, error), error) {
	switch c := c.(type) {
	case *file.Int32ColumnChunkReader:
		return nextValue(c, c.ReadBatchInPage, func(b []byte, v int32) []byte { return binary.LittleEndian.AppendUint32(b, uint32(v)) }), nil
	case *file.Int64ColumnChunkReader:
		return nextValue(c, c.ReadBatchInPage, func(b []byte, v int64) []byte { return binary.LittleEndian.AppendUint64(b, uint64(v)) }), nil
	case *file.BooleanColumnChunkReader:
		return nextValue(c, c.ReadBatchInPage, appendBool), nil
	case *file.ByteArrayColumnChunkReader:
		return nextValue(c, c.ReadBatchInPage, func(b []byte, v parquet.ByteArray) []byte { return appendString(b, v) }), nil
	}
	return nil, fmt.Errorf("no key values of the Parquet type %s", c.Type())
}

func nextValue[T any](c file.ColumnChunkReader, read func(n int64, values []T, defs, reps []int16) (int64, int, error), encode func([]byte, T) []byte) func([]byte) ([]byte, error) {
	most := c.Descriptor().MaxDefinitionLevel() // of a value; less is a null
	values, defs := make([]T, deletedKeyBatchRows), make([]int16, deletedKeyBatchRows)
	row, rows, at := 0, 0, 0
	return func(b []byte) ([]byte, error) {
		for row == rows {
			if !c.HasNext() {
				if err := c.Err(); err != nil {
					return nil, err
				}
				return nil, fmt.Errorf("the column %q ends before its row group", c.Descriptor().Name())
			}
			n, _, err := read(deletedKeyBatchRows, values, defs, nil)
			if err != nil {
				return nil, err
			}
			row, rows, at = 0, int(n), 0
		}
		row++
		if most > 0 && defs[row-1] < most {
			return append(b, 0), nil
		}
		at++
		return encode(append(b, 1), values[at-1]), nil
	}
}

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}

func appendString[T string | parquet.ByteArray](b []byte, v T) []byte {
	return append(binary.AppendUvarint(b, uint64(len(v))), v...)
}
