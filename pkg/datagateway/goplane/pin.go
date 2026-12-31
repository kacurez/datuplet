package goplane

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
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

func (pt *pinnedTable) CheckIncrement(ctx context.Context, from int64) (unusable, err error) {
	cctx, stop := callContext(ctx, pt.p.ctx)
	defer stop()
	return checkIncrement(from, pt.SnapshotID(), pt.t.SnapshotByID, &walkIO{ctx: cctx, load: pt.p.loadIO, creds: pt.creds, location: pt.t.Location()})
}

// walkIO opens the files of a walk over snapshots with one IO, which it replaces
// when its credentials would not outlast one more file. It opens nothing once ctx
// is done.
type walkIO struct {
	iceio.IO // nil until the first Open
	ctx      context.Context
	load     ioLoader
	creds    datagateway.CredsSource // nil for a local table
	location string
	used     catalogwriter.Creds // of IO
}

func (w *walkIO) Open(name string) (iceio.File, error) {
	if err := w.ctx.Err(); err != nil {
		return nil, err
	}
	if w.IO == nil || w.used != nil && !validFor(w.used, time.Now()) {
		var src datagateway.CredsSource
		used := &usedCreds{CredsSource: w.creds}
		if w.creds != nil {
			src = used
		}
		fsys, err := openIO(w.ctx, w.load, src, w.location)
		if err != nil {
			return nil, err
		}
		w.IO, w.used = fsys, used.last
	}
	return w.IO.Open(name)
}

// usedCreds keeps the credentials that Get returned last.
type usedCreds struct {
	datagateway.CredsSource
	last catalogwriter.Creds
}

func (u *usedCreds) Get(ctx context.Context) (catalogwriter.Creds, error) {
	c, err := u.CredsSource.Get(ctx)
	u.last = c
	return c, err
}

func (pt *pinnedTable) OtherWriter(pipeline, component string) string {
	return otherWriter(pt.SnapshotID(), pipeline, component, pt.t.SnapshotByID)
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
//
// The length of the range is not limited: iceberg-go leaves out counters that are
// 0, so every append of a gateway needs its manifest list read, and a consumer
// that runs once a day after a producer that runs every minute has over a
// thousand of them. To take that for a rewrite would fail the input. The caller's
// context ends the walk between two files.
func checkIncrement(from, to int64, lookup table.SnapshotLookup, fsys iceio.IO) (unusable, err error) {
	if to == 0 {
		return fmt.Errorf("it was read up to snapshot %d, and now has no snapshot", from), nil
	}
	if lookup(from) == nil {
		return fmt.Errorf("snapshot %d, up to which it was read, is expired", from), nil
	}
	between, found := table.AncestorsBetween(to, from, lookup)
	if !found {
		return fmt.Errorf("snapshot %d, up to which it was read, is not in the history of the current snapshot %d: the table was rolled back, or snapshots in between are expired", from, to), nil
	}
	for i := len(between) - 1; i >= 0; i-- {
		if unusable, err := checkAppends(&between[i], fsys); unusable != nil || err != nil {
			return unusable, err
		}
	}
	return nil, nil
}

// checkAppends returns why the snapshot is not one that only adds rows, or
// replaces files with others that hold the same rows (operation replace:
// compaction, a rewrite of manifests).
func checkAppends(s *table.Snapshot, fsys iceio.IO) (unusable, err error) {
	if s.Summary == nil {
		return fmt.Errorf("snapshot %d does not say what it did", s.SnapshotID), nil
	}
	switch op := s.Summary.Operation; op {
	case table.OpReplace:
		return nil, nil
	case table.OpAppend:
		counted := true
		for _, key := range []string{"added-delete-files", "deleted-data-files"} {
			switch n := s.Summary.Properties[key]; n {
			case "0":
			case "":
				counted = false
			default:
				return fmt.Errorf("snapshot %d (operation %s) has %s %s", s.SnapshotID, op, key, n), nil
			}
		}
		if counted {
			return nil, nil
		}
		return checkManifests(s, fsys)
	default:
		return fmt.Errorf("snapshot %d (operation %s) replaced or deleted rows", s.SnapshotID, op), nil
	}
}

// checkManifests does what the counters of an append do, which are optional: a
// writer leaves them out when they are 0, or altogether. The manifests that the
// snapshot added must have no new delete file and no removed file. Where they
// have no counts either, which format version 1 allows, their entries tell.
func checkManifests(s *table.Snapshot, fsys iceio.IO) (unusable, err error) {
	list, err := s.Manifests(fsys)
	if err != nil {
		return nil, fmt.Errorf("read the manifest list of snapshot %d: %w", s.SnapshotID, err)
	}
	for _, m := range list {
		if m.SnapshotID() != s.SnapshotID {
			continue
		}
		added, removed := m.AddedDataFiles(), m.DeletedDataFiles()
		if added < 0 || removed < 0 {
			added, removed = 0, 0
			for e, err := range m.Entries(fsys, false) {
				if err != nil {
					return nil, fmt.Errorf("read a manifest of snapshot %d: %w", s.SnapshotID, err)
				}
				switch {
				case e.SnapshotID() != s.SnapshotID:
				case e.Status() == iceberg.EntryStatusADDED:
					added++
				case e.Status() == iceberg.EntryStatusDELETED:
					removed++
				}
			}
		}
		switch {
		case removed > 0:
			return fmt.Errorf("snapshot %d (operation %s) removed files", s.SnapshotID, s.Summary.Operation), nil
		case added > 0 && m.ManifestContent() == iceberg.ManifestContentDeletes:
			return fmt.Errorf("snapshot %d (operation %s) added delete files", s.SnapshotID, s.Summary.Operation), nil
		}
	}
	return nil, nil
}

// otherWriter names who, other than the component of the pipeline, made a
// snapshot whose rows may still be in the table: one that added rows, back to
// where the component itself replaced everything. A snapshot that does not say
// who made it counts as another writer's. Expired ones are not seen.
func otherWriter(current int64, pipeline, component string, lookup table.SnapshotLookup) string {
	for _, s := range table.AncestorsOf(current, lookup) {
		if s.Summary == nil {
			return fmt.Sprintf("an unknown writer (snapshot %d)", s.SnapshotID)
		}
		p := s.Summary.Properties
		name, known := p["datuplet.component"]
		switch op := s.Summary.Operation; {
		case known && name == component && p["datuplet.pipeline"] == pipeline:
			if p["datuplet.write-mode"] == iospec.WriteModeReplace {
				return ""
			}
		case op == table.OpReplace || op == table.OpDelete: // added no rows
		case known:
			return fmt.Sprintf("component %q of pipeline %q (snapshot %d)", name, p["datuplet.pipeline"], s.SnapshotID)
		default:
			return fmt.Sprintf("an unknown writer (snapshot %d)", s.SnapshotID)
		}
	}
	return ""
}
