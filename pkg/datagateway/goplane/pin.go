package goplane

import (
	"context"
	"errors"
	"fmt"

	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

// pinnedTable is a loaded table, which is not loaded again.
type pinnedTable struct {
	p     *Plane
	t     *table.Table
	creds datagateway.CredsSource
}

// PinTable loads the table and keeps what it loaded.
func (p *Plane) PinTable(ctx context.Context, namespace, name string) (datagateway.PinnedTable, error) {
	if p.cfg.Tables == nil {
		return nil, errors.New("goplane: no table loader configured for reads")
	}
	cctx, stop := callContext(ctx, p.ctx)
	defer stop()
	t, creds, err := p.cfg.Tables.LoadTable(cctx, namespace, name)
	if err != nil {
		return nil, fmt.Errorf("goplane: load %s.%s: %w", namespace, name, err)
	}
	return &pinnedTable{p: p, t: t, creds: creds}, nil
}

func (pt *pinnedTable) UUID() uuid.UUID { return pt.t.Metadata().TableUUID() }

func (pt *pinnedTable) SnapshotID() int64 {
	if s := pt.t.CurrentSnapshot(); s != nil {
		return s.SnapshotID
	}
	return 0
}

func (pt *pinnedTable) CheckIncrement(from int64) error {
	return checkIncrement(from, pt.SnapshotID(), pt.t.SnapshotByID)
}

func (pt *pinnedTable) OpenReader(ctx context.Context, spec datagateway.ReaderSpec) (datagateway.TableReader, error) {
	r, err := pt.p.openReader(ctx, spec, pt)
	if err != nil {
		return nil, err // no typed-nil TableReader
	}
	return r, nil
}

// checkIncrement walks the snapshots after from up to to. The incremental scan
// does not replace it: that skips a snapshot which changes rows, and accepts an
// expired from in one case.
func checkIncrement(from, to int64, lookup table.SnapshotLookup) error {
	if to == 0 {
		return fmt.Errorf("it was read up to snapshot %d, and now has no snapshot", from)
	}
	if lookup(from) == nil {
		return fmt.Errorf("snapshot %d, up to which it was read, is expired", from)
	}
	between, found := table.AncestorsBetween(to, from, lookup)
	if !found {
		return fmt.Errorf("snapshot %d, up to which it was read, is not in the history of the current snapshot %d: the table was rolled back, or snapshots in between are expired", from, to)
	}
	for i := len(between) - 1; i >= 0; i-- {
		if err := checkAppends(&between[i]); err != nil {
			return err
		}
	}
	return nil
}

// checkAppends fails unless the snapshot only adds rows, or replaces files with
// others that hold the same rows (operation replace: compaction, a rewrite of
// manifests).
func checkAppends(s *table.Snapshot) error {
	if s.Summary == nil {
		return fmt.Errorf("snapshot %d does not say what it did", s.SnapshotID)
	}
	switch op := s.Summary.Operation; op {
	case table.OpReplace:
		return nil
	case table.OpAppend:
		for _, key := range []string{"added-delete-files", "deleted-data-files"} {
			if n := s.Summary.Properties[key]; n != "" && n != "0" {
				return fmt.Errorf("snapshot %d (operation %s) has %s %s", s.SnapshotID, op, key, n)
			}
		}
		return nil
	default:
		return fmt.Errorf("snapshot %d (operation %s) replaced or deleted rows", s.SnapshotID, op)
	}
}
