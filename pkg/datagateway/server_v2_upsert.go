package datagateway

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	dglakekeeper "github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func invalidKey(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidKey}, args...)...)
}

// checkUpsert checks what an upsert output declares, and the columns of its rows
// if sch is known, before its table is created.
func checkUpsert(out *iospec.Output, bucket, table string, sch *schema.Schema) error {
	if out.WriteMode() != iospec.WriteModeUpsert {
		return nil
	}
	if keyContents[out.Strategy()] == "" {
		return invalidKey("table %s.%s: unknown write.strategy %q", bucket, table, out.Strategy())
	}
	key := out.Key()
	if len(key) == 0 {
		return invalidKey("table %s.%s: write.mode upsert needs write.key, the columns that identify a row", bucket, table)
	}
	for i, c := range key {
		if slices.Contains(key[:i], c) {
			return invalidKey("table %s.%s: column %q is in write.key twice", bucket, table, c)
		}
	}
	var sources []string
	for _, f := range out.PartitionBy {
		if f.EffectiveTransform() != "void" {
			sources = append(sources, f.Column)
		}
	}
	if err := checkPartitionKey(key, sources, bucket, table); err != nil {
		return err
	}
	if sch == nil {
		return nil
	}
	columns := sch.Columns()
	for _, c := range key {
		i := sch.ColumnIndex(c)
		if i < 0 {
			return invalidKey("table %s.%s: the rows have no column %q, which is in write.key", bucket, table, c)
		}
		switch t := columns[i].Type; t {
		case schema.TypeFloat32, schema.TypeFloat64, schema.TypeBinary, schema.TypeVariant:
			return invalidKeyType(bucket, table, c, t)
		}
	}
	return nil
}

func invalidKeyType(bucket, table, column string, typ fmt.Stringer) error {
	return invalidKey("table %s.%s: column %q has type %s, which cannot be in write.key: use int, long, string, boolean, date or timestamp columns", bucket, table, column, typ)
}

// checkUpsertTarget checks the key of an upsert output against its table.
func checkUpsertTarget(out *iospec.Output, bucket, table string, target *dglakekeeper.WriterTarget) error {
	if out.WriteMode() != iospec.WriteModeUpsert || target == nil {
		return nil
	}
	if target.FormatVersion < 2 {
		return invalidKey("table %s.%s has format version %d; write.mode upsert needs 2 or later", bucket, table, target.FormatVersion)
	}
	for _, c := range out.Key() {
		f, ok := tableColumn(target.Schema, c)
		if !ok {
			return invalidKey("table %s.%s has no column %q, which is in write.key", bucket, table, c)
		}
		if !KeyType(f.Type) {
			return invalidKeyType(bucket, table, c, f.Type)
		}
	}
	var sources []string
	for _, f := range target.Spec.Fields() {
		if _, void := f.Transform.(iceberg.VoidTransform); !void {
			name, _ := target.Schema.FindColumnName(f.SourceID())
			sources = append(sources, name)
		}
	}
	return checkPartitionKey(out.Key(), sources, bucket, table)
}

// checkPartitionKey fails unless the key has the columns the table is
// partitioned by. An equality delete applies to its own partition only, so a row
// that moved to another one would leave its old version behind.
func checkPartitionKey(key, sources []string, bucket, table string) error {
	var missing []string
	for _, c := range sources {
		if !slices.Contains(key, c) && !slices.Contains(missing, c) {
			missing = append(missing, c)
		}
	}
	if len(missing) > 0 {
		return invalidKey("table %s.%s is partitioned by %s, which write.key does not have: an upsert would not find the row in another partition; add it to the key, or write to a table without that partitioning", bucket, table, strings.Join(missing, ", "))
	}
	return nil
}

// keySet returns the key set that the writers of ws's table share, nil if it is
// not upserted.
func (s *ServerV2) keySet(ws *writerState) (KeySet, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := slices.IndexFunc(s.outputs, func(t *outputTable) bool { return t.bucket == ws.bucket && t.table == ws.table })
	if i < 0 || s.outputs[i].mode != icebergjob.WriteModeUpsert {
		return nil, nil
	}
	t := s.outputs[i]
	if t.keys != nil {
		return t.keys, nil
	}
	var err error
	t.keys, err = s.plane.OpenKeySet(KeySetSpec{
		Key:           t.key,
		MaxKeys:       s.upsertMaxKeys(),
		DataPrefix:    ws.basePath,
		FilePrefix:    filePrefix(s.config.GetRunID(), s.attempt, "deletes"),
		Creds:         ws.creds,
		Table:         ws.bucket + "." + ws.table,
		PartitionSpec: ws.partSpec,
		TableSchema:   ws.tableSchema,
	})
	return t.keys, err
}

func (s *ServerV2) upsertMaxKeys() int64 {
	return cmp.Or(s.upsertKeys, iospec.DefaultMaxPendingDeleteKeys)
}

func (s *ServerV2) maxPendingDeleteKeys() int64 {
	return cmp.Or(s.pendingDeletes, iospec.DefaultMaxPendingDeleteKeys)
}

// addKeyFiles writes the keys of the upserted tables of intent, one equality
// delete file per partition, and adds the files to it. By copy-on-write they are
// not committed: they tell the commit, whoever makes it, which rows to replace.
// An error means that nothing is committed.
func (s *ServerV2) addKeyFiles(ctx context.Context, outputs []*outputTable, intent *commitproto.Intent) error {
	type upsert struct {
		to   *commitproto.TableIntent
		from *outputTable
	}
	var upserts []upsert
	for i := range intent.Tables {
		in := &intent.Tables[i]
		if in.Mode != iospec.WriteModeUpsert {
			continue
		}
		at := slices.IndexFunc(outputs, func(t *outputTable) bool { return t.bucket == in.Namespace && t.table == in.Table })
		upserts = append(upserts, upsert{in, outputs[at]})
	}
	// All of them first: a refusal then leaves no delete file behind.
	for _, u := range upserts {
		if u.to.Strategy != iospec.StrategyEqualityDelete {
			continue // leaves no deletes
		}
		if err := s.checkPendingDeletes(ctx, u.from); err != nil {
			return err
		}
	}
	for _, u := range upserts {
		files, err := u.from.keys.WriteDeletes(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return commitCancelled(ctx.Err(), "nothing was committed")
			}
			return status.Errorf(codes.Unavailable, "nothing was committed: %v", err)
		}
		ws := u.from.writers[slices.IndexFunc(u.from.writers, func(ws *writerState) bool { return ws.tableSchema != nil })]
		for _, f := range files {
			file, err := intentFile(f, ws.tableSchema, ws.partSpec)
			if err != nil {
				return status.Errorf(codes.FailedPrecondition, "nothing was committed: table %s: %v", u.to.Name(), err)
			}
			file.Content = keyContents[u.to.Strategy]
			u.to.Files = append(u.to.Files, file)
		}
	}
	return nil
}

// checkPendingDeletes refuses an upsert of t that would leave more deleted keys
// in the table than readers can be asked to load, or that cannot be made. The
// keys count for a table without rows too: a concurrent commit can add some
// before this one, which then deletes.
func (s *ServerV2) checkPendingDeletes(ctx context.Context, t *outputTable) error {
	if s.lakekeeperResolver == nil {
		return nil
	}
	unavailable := func(err error) error {
		return status.Errorf(codes.Unavailable, "nothing was committed: look up the deletes of table %s.%s: %v", t.bucket, t.table, err)
	}
	cat, err := s.lakekeeperResolver.Catalog(ctx)
	if err != nil {
		return unavailable(err)
	}
	tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier(t.bucket, t.table))
	if err != nil {
		return unavailable(err)
	}
	limit, n := s.maxPendingDeleteKeys(), t.keys.Len()
	// Counted only until this run no longer fits.
	pending, err := icebergjob.CheckPendingDeletes(ctx, tbl, limit-n)
	switch {
	case icebergjob.IsNotApplicable(err):
		return status.Errorf(codes.FailedPrecondition, "nothing was committed: table %s.%s: %v", t.bucket, t.table, err)
	case err != nil:
		return unavailable(err)
	case n > limit:
		return status.Errorf(codes.FailedPrecondition, "nothing was committed: table %s.%s: this run would add %d keys, more than the %d that can be pending (gateway.maxPendingDeleteKeys), because every reader loads them; use write.strategy copy_on_write, which leaves no deletes, split the rows into smaller runs, or load a new table with write.mode replace", t.bucket, t.table, n, limit)
	case pending > limit-n:
		return status.Errorf(codes.FailedPrecondition, "nothing was committed: table %s.%s has at least %d pending equality deletes, and this run would add %d: the limit is %d (gateway.maxPendingDeleteKeys), because every reader loads them; compact the table with the iceberg-maintenance component and run it again, or use write.strategy copy_on_write, which leaves no deletes", t.bucket, t.table, pending, n, limit)
	}
	return checkReadable(t, pending, t.keys.Len())
}
