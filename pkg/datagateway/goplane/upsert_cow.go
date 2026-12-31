package goplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

const (
	keyLookups   = 8 // files whose key columns are read at a time
	fileRewrites = 2 // files rewritten at a time; each can hold a sort buffer
)

// rewriter is the icebergjob.Rewriter of one commit to one table. Its keys come
// from the key files alone, so that a recovery works as the first commit does.
type rewriter struct {
	p                *Plane
	namespace, table string
	prefix           string // of the names of the files it writes

	creds  datagateway.CredsSource
	loaded bool // creds, nil for a local table

	// What was read and written for the attempts before, while the table keeps
	// its layout.
	layout string
	keys   *runKeys

	mu    sync.Mutex
	done  map[string]*icebergjob.Rewritten // by fileState, nil for a file without the keys
	files int                              // rewrites started
}

// OpenRewriter returns the rewriter of one commit.
func (p *Plane) OpenRewriter(namespace, table string) icebergjob.Rewriter {
	return &rewriter{p: p, namespace: namespace, table: table, prefix: "part-cow-" + uuid.NewString()[:13]}
}

func (w *rewriter) Rewrite(ctx context.Context, tbl *table.Table, keyFiles []iceberg.DataFile) ([]icebergjob.Rewritten, error) {
	if tbl.CurrentSnapshot() == nil {
		return nil, nil
	}
	ctx, stop := callContext(ctx, w.p.ctx)
	defer stop()
	if w.p.cfg.Tables == nil {
		return nil, errors.New("goplane: no table loader configured for reads")
	}
	if !w.loaded {
		_, creds, err := w.p.cfg.Tables.LoadTable(ctx, w.namespace, w.table)
		if err != nil {
			return nil, fmt.Errorf("goplane: credentials of %s.%s: %w", w.namespace, w.table, err)
		}
		w.creds, w.loaded = creds, true
	}
	r, err := w.p.openReader(ctx, datagateway.ReaderSpec{Namespace: w.namespace, Table: w.table}, &pinnedTable{p: w.p, t: tbl, creds: w.creds})
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if len(r.tasks) == 0 {
		return nil, nil
	}
	m := tbl.Metadata()
	if layout := fmt.Sprint(m.DefaultPartitionSpec(), m.DefaultSortOrder(), tbl.Schema().ID); w.keys == nil || w.layout != layout {
		if w.keys, err = loadRunKeys(ctx, r, tbl, keyFiles); err != nil {
			return nil, err
		}
		w.layout, w.done = layout, map[string]*icebergjob.Rewritten{}
	}

	var files [][]table.FileScanTask
	at := map[string]int{}
	for _, t := range r.tasks {
		path := t.File.FilePath()
		i, ok := at[path]
		if !ok {
			i, at[path] = len(files), len(files)
			files = append(files, nil)
		}
		files[i] = append(files[i], t)
	}
	bound := table.New(tbl.Identifier(), m, tbl.MetadataLocation(),
		func(ctx context.Context) (iceio.IO, error) { return r.openIO(ctx, r.location) }, nil)

	// First the files that have a key, then their rewrites.
	hit := make([]bool, len(files))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(keyLookups)
	for i, tasks := range files {
		if may, err := w.keys.mayHave(tbl, tasks[0].File); err != nil {
			return nil, errors.Join(err, g.Wait())
		} else if !may {
			continue
		}
		state := fileState(tasks)
		if res, ok := w.earlier(state); ok {
			hit[i] = res != nil
			continue
		}
		g.Go(func() (err error) {
			if hit[i], err = w.keys.in(gctx, bound, tasks); err == nil && !hit[i] {
				w.finish(state, nil)
			}
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	out := make([]icebergjob.Rewritten, len(slices.DeleteFunc(slices.Clone(hit), func(h bool) bool { return !h })))
	n := -1
	g, gctx = errgroup.WithContext(ctx)
	g.SetLimit(fileRewrites)
	for i, tasks := range files {
		if !hit[i] {
			continue
		}
		n++
		n, state := n, fileState(tasks)
		if res, _ := w.earlier(state); res != nil {
			out[n] = *res
			out[n].Source = tasks[0].File
			continue
		}
		g.Go(func() error {
			res, err := w.rewrite(gctx, r, bound, tasks)
			if err != nil {
				return err
			}
			w.finish(state, res)
			out[n] = *res
			return nil
		})
	}
	return out, g.Wait()
}

func (w *rewriter) earlier(state string) (res *icebergjob.Rewritten, ok bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	res, ok = w.done[state]
	return res, ok
}

func (w *rewriter) finish(state string, res *icebergjob.Rewritten) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.done[state] = res
}

// fileState identifies a data file and the deletes that apply to it, of which
// tasks are the parts. A rewrite stays valid while it does not change: another
// file, or a new delete, has another path or sequence number.
func fileState(tasks []table.FileScanTask) string {
	number := func(n *int64) string {
		if n == nil {
			return "-"
		}
		return fmt.Sprint(*n)
	}
	t := tasks[0]
	var deletes []string
	for _, t := range tasks {
		for _, df := range slices.Concat(t.DeleteFiles, t.EqualityDeleteFiles, t.DeletionVectorFiles) {
			deletes = append(deletes, fmt.Sprintf("%s@%s", df.FilePath(), number(df.ContentOffset())))
		}
	}
	slices.Sort(deletes)
	return fmt.Sprintf("%q %s %s %d %d %q", t.File.FilePath(), number(t.DataSequenceNumber), number(t.FirstRowID),
		t.File.Count(), t.File.FileSizeBytes(), slices.Compact(deletes))
}

// rewrite writes the rows of the data file of tasks that have none of the keys.
// The reader applies the deletes there are.
func (w *rewriter) rewrite(ctx context.Context, r *reader, tbl *table.Table, tasks []table.FileScanTask) (*icebergjob.Rewritten, error) {
	res := &icebergjob.Rewritten{Source: tasks[0].File}
	sc := tbl.Schema()
	opts := []table.ScanOption{table.WithMaxConcurrency(1)}
	// A file from before the table was upgraded to v3 has no row ids to keep.
	if res.Lineage = tbl.Metadata().Version() >= 3 && !slices.ContainsFunc(tasks, func(t table.FileScanTask) bool { return t.FirstRowID == nil }); res.Lineage {
		sc = iceberg.SchemaWithRowLineage(sc)
		opts = append(opts, table.WithRowLineage())
	}
	stream, err := r.newStream(tasks)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	stream.scan = tbl.Scan(opts...)
	defer stream.scan.Close()
	if stream.schema, err = table.SchemaToArrowSchema(sc, nil, true, false); err != nil {
		return nil, fmt.Errorf("goplane: arrow schema of %s.%s: %w", w.namespace, w.table, err)
	}

	w.mu.Lock()
	w.files++
	name := fmt.Sprintf("%s-%05d", w.prefix, w.files)
	w.mu.Unlock()
	spec := tbl.Spec()
	clusterBy, orderID := lakekeeper.ClusterColumns(tbl)
	out, err := w.p.OpenTableWriter(ctx, datagateway.WriterSpec{
		DataPrefix: strings.TrimRight(tbl.Location(), "/") + "/data/", FilePrefix: name, Creds: w.creds, Table: w.namespace + "." + w.table,
		Schema: stream.schema, TableSchema: sc, FieldIDs: true, PartitionSpec: &spec,
		ClusterBy: clusterBy, SortOrderID: orderID, BufferBytes: defaultSortBufferBytes,
	})
	if err != nil {
		return nil, err
	}
	defer out.Abort()
	for {
		rec, err := stream.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if rec, err = w.keys.filter.apply(ctx, rec); err != nil {
			return nil, err
		}
		if rec.NumRows() > 0 {
			err = out.Write(ctx, rec)
		}
		rec.Release()
		if err != nil {
			return nil, err
		}
	}
	files, err := out.Close(ctx)
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		res.Files = append(res.Files, icebergjob.SurvivorFile{Path: f.Path, Partition: f.Partition, SortOrderID: f.SortOrderID})
	}
	return res, nil
}

// runKeys are the keys of one run.
type runKeys struct {
	filter *rowFilter // drops the rows with one of them
	table  *keyTable
	types  []iceberg.Type            // of the key columns
	parts  map[string][]columnValues // by icebergjob.PartitionKey, the values of each key column
}

func loadRunKeys(ctx context.Context, r *reader, tbl *table.Table, files []iceberg.DataFile) (*runKeys, error) {
	if len(files) == 0 {
		return nil, fmt.Errorf("goplane: upsert of %s.%s without key files", r.spec.Namespace, r.spec.Table)
	}
	// Nothing limits their memory here: the run that wrote them had them in
	// memory, and without them the commit could never be made.
	d := &deletedKeys{r: r, budget: math.MaxInt64}
	t := &keyTable{ids: files[0].EqualityFieldIDs(), cols: d.keyColumns(files[0]), last: map[string]int64{}}
	if len(t.cols) == 0 {
		return nil, fmt.Errorf("goplane: the columns %v of the key files of %s.%s cannot be a key", t.ids, r.spec.Namespace, r.spec.Table)
	}
	d.r = nil // it ends before the keys do
	k := &runKeys{filter: &rowFilter{d: d, tables: []*keyTable{t}}, table: t, parts: map[string][]columnValues{}}
	for _, c := range t.cols {
		k.types = append(k.types, tbl.Schema().Field(c).Type)
	}
	for _, f := range files {
		part, err := icebergjob.PartitionKey(tbl.Spec(), f.Partition())
		if err != nil {
			return nil, fmt.Errorf("goplane: key file %s: %w", f.FilePath(), err)
		}
		values := k.parts[part]
		if values == nil {
			values = make([]columnValues, len(t.cols))
			k.parts[part] = values
		}
		err = r.readKeys(ctx, f.FilePath(), t.ids, func(key []arrow.Array, rows int) error {
			for j, a := range key {
				if err := values[j].add(a); err != nil {
					return err
				}
			}
			return d.add(t, key, rows, 1) // above the sequence number of filter
		})
		if err != nil {
			return nil, fmt.Errorf("goplane: keys of %s.%s: %w", r.spec.Namespace, r.spec.Table, err)
		}
	}
	for _, values := range k.parts {
		for j := range values {
			values[j].sort()
		}
	}
	return k, nil
}

// mayHave reports whether the partition and the column bounds of df leave room
// for one of the keys. A file of the current spec can only have the keys of its
// own partition, because the key has the columns the table is partitioned by.
func (k *runKeys) mayHave(tbl *table.Table, df iceberg.DataFile) (bool, error) {
	overlap := func(values []columnValues) bool {
		for j, id := range k.table.ids {
			if !values[j].overlap(k.types[j], df.LowerBoundValues()[id], df.UpperBoundValues()[id]) {
				return false
			}
		}
		return true
	}
	if int(df.SpecID()) == tbl.Metadata().DefaultPartitionSpec() {
		part, err := icebergjob.PartitionKey(tbl.Spec(), df.Partition())
		if err != nil {
			return false, fmt.Errorf("goplane: data file %s: %w", df.FilePath(), err)
		}
		values, ok := k.parts[part]
		return ok && overlap(values), nil
	}
	for _, values := range k.parts {
		if overlap(values) {
			return true, nil
		}
	}
	return false, nil
}

// in reports whether a row of the data file of tasks has one of the keys. It
// reads only the key columns, and does not apply equality deletes: a rewrite for
// the sake of a row that one of them removed does no harm.
func (k *runKeys) in(ctx context.Context, tbl *table.Table, tasks []table.FileScanTask) (bool, error) {
	names := make([]string, len(k.table.cols))
	for j, c := range k.table.cols {
		names[j] = tbl.Schema().Field(c).Name
	}
	scan := tbl.Scan(table.WithMaxConcurrency(1), table.WithSelectedFields(names...))
	defer scan.Close()
	tasks = slices.Clone(tasks)
	for i := range tasks {
		tasks[i].Residual, tasks[i].EqualityDeleteFiles = nil, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	_, seq, err := scan.ReadTasks(ctx, tasks)
	path := tasks[0].File.FilePath()
	if err != nil {
		return false, fmt.Errorf("goplane: read the keys of %s: %w", path, err)
	}
	for rec, err := range seq {
		if err != nil {
			return false, fmt.Errorf("goplane: read the keys of %s: %w", path, err)
		}
		found, err := k.anyOf(rec, names)
		rec.Release()
		if found || err != nil {
			return found, err
		}
	}
	return false, ctx.Err()
}

func (k *runKeys) anyOf(rec arrow.RecordBatch, names []string) (bool, error) {
	key := make([]arrow.Array, len(names))
	for j, name := range names {
		at := rec.Schema().FieldIndices(name)
		if len(at) != 1 {
			return false, fmt.Errorf("goplane: a batch with %d columns %q", len(at), name)
		}
		key[j] = rec.Column(at[0])
	}
	encode, err := keyEncoder(key)
	if err != nil {
		return false, err
	}
	var buf []byte
	for i := range int(rec.NumRows()) {
		buf = encode(buf[:0], i)
		if _, ok := k.table.last[string(buf)]; ok {
			return true, nil
		}
	}
	return false, nil
}

// columnValues are the values of one key column, in ints or in strs by the
// column's type.
type columnValues struct {
	ints []int64
	strs []string
}

func (v *columnValues) add(a arrow.Array) error {
	for i := range a.Len() {
		if a.IsNull(i) {
			return errors.New("a key has a null")
		}
		switch a := a.(type) {
		case *array.Int32:
			v.ints = append(v.ints, int64(a.Value(i)))
		case *array.Date32:
			v.ints = append(v.ints, int64(a.Value(i)))
		case *array.Int64:
			v.ints = append(v.ints, a.Value(i))
		case *array.Timestamp:
			v.ints = append(v.ints, int64(a.Value(i)))
		case *array.Boolean:
			v.ints = append(v.ints, boolInt(a.Value(i)))
		case *array.String:
			v.strs = append(v.strs, strings.Clone(a.Value(i)))
		default:
			return fmt.Errorf("no key values of type %s", a.DataType())
		}
	}
	return nil
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func (v *columnValues) sort() {
	slices.Sort(v.ints)
	slices.Sort(v.strs)
	v.ints, v.strs = slices.Clip(slices.Compact(v.ints)), slices.Clip(slices.Compact(v.strs))
}

// overlap reports whether a value is within the bounds of a data file's column
// of type typ; without readable bounds it may be.
func (v *columnValues) overlap(typ iceberg.Type, lower, upper []byte) bool {
	lo, loStr, okLo := boundValue(typ, lower)
	hi, hiStr, okHi := boundValue(typ, upper)
	if !okLo || !okHi {
		return true
	}
	if len(v.strs) > 0 {
		i, _ := slices.BinarySearch(v.strs, loStr)
		return i < len(v.strs) && v.strs[i] <= hiStr
	}
	i, _ := slices.BinarySearch(v.ints, lo)
	return i < len(v.ints) && v.ints[i] <= hi
}

func boundValue(typ iceberg.Type, b []byte) (n int64, s string, ok bool) {
	lit, err := iceberg.LiteralFromBytes(typ, b)
	if err != nil {
		return 0, "", false
	}
	switch lit := lit.(type) {
	case iceberg.Int32Literal:
		return int64(lit), "", true
	case iceberg.Int64Literal:
		return int64(lit), "", true
	case iceberg.DateLiteral:
		return int64(lit), "", true
	case iceberg.TimestampLiteral:
		return int64(lit), "", true
	case iceberg.BoolLiteral:
		return boolInt(bool(lit)), "", true
	case iceberg.StringLiteral:
		return 0, string(lit), true
	}
	return 0, "", false
}
