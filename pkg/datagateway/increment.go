package datagateway

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// increment is what this attempt reads of an input in read.mode new: the rows
// added after snapshot from, 0 for the whole table, up to the pinned one.
type increment struct {
	in            *iospec.Input
	bucket, table string
	pin           PinnedTable // nil if the table could not be loaded
	from          int64
	err           error // why the input cannot be read

	readers []*readerState // every one opened, under ServerV2.mu
}

func (inc *increment) name() string { return inc.bucket + "." + inc.table }

// incrementPlan covers all inputs in read.mode new. They are planned together,
// when the first is opened: if one of them has to be read in full again, so do
// the others, because the append outputs are then replaced and would lose what
// earlier increments of the others wrote.
type incrementPlan struct {
	inputs  []*increment
	pins    map[string]PinnedTable // by <bucket>.<table>
	refresh bool                   // the component starts over
}

func (p *incrementPlan) input(name string) *increment {
	for _, inc := range p.inputs {
		if inc.in.Name() == name {
			return inc
		}
	}
	return nil
}

// incrementPlanner makes the plan once. mu is held while the tables load,
// and never taken under ServerV2.mu.
type incrementPlanner struct {
	mu   sync.Mutex
	plan atomic.Pointer[incrementPlan]
}

// readsIncrement reports whether an input in read.mode new names the table.
func (s *ServerV2) readsIncrement(bucket, table string) bool {
	for i := range s.config.Inputs {
		in := &s.config.Inputs[i]
		if b, t := in.BucketAndTable(); in.ReadMode() == iospec.ReadModeNew && b == bucket && t == table {
			return true
		}
	}
	return false
}

// openPinned opens the reader of an input whose table an input in read.mode new
// names. Every such reader of the session, of whichever input, reads the
// snapshot the table had when the plan was made. The increment is nil when in
// itself has another mode.
func (s *ServerV2) openPinned(ctx context.Context, in *iospec.Input, spec ReaderSpec) (TableReader, *increment, *incrementPlan, error) {
	plan, inc, err := s.planFor(ctx, in)
	if err != nil {
		return nil, nil, nil, err
	}
	pin := plan.pins[spec.Namespace+"."+spec.Table]
	if inc != nil {
		spec.FromSnapshotID = inc.from
	} else if pin == nil {
		tr, err := s.plane.OpenTableReader(ctx, spec)
		return tr, nil, plan, err
	}
	tr, err := pin.OpenReader(ctx, spec)
	return tr, inc, plan, err
}

// planFor returns the plan, and the increment of in. A plan that does not serve
// in is not kept: no input has been read by it.
func (s *ServerV2) planFor(ctx context.Context, in *iospec.Input) (*incrementPlan, *increment, error) {
	s.increments.mu.Lock()
	defer s.increments.mu.Unlock()
	plan := s.increments.plan.Load()
	if plan == nil {
		plan = s.planIncrements(ctx)
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
	}
	var inc *increment
	if in.ReadMode() == iospec.ReadModeNew {
		if inc = plan.input(in.Name()); inc.err != nil {
			return nil, nil, inc.err
		}
	}
	if s.increments.plan.CompareAndSwap(nil, plan) {
		plan.log()
	}
	return plan, inc, nil
}

func (s *ServerV2) planIncrements(ctx context.Context) *incrementPlan {
	plan := &incrementPlan{pins: map[string]PinnedTable{}}
	begun := s.begun
	if begun == nil { // a server without a protocol (tests)
		begun = &commitproto.BeginResponse{}
	}
	plan.refresh = begun.FullRefresh
	loadErrs := map[string]error{}
	for i := range s.config.Inputs {
		in := &s.config.Inputs[i]
		if in.ReadMode() != iospec.ReadModeNew {
			continue
		}
		inc := &increment{in: in}
		inc.bucket, inc.table = in.BucketAndTable()
		plan.inputs = append(plan.inputs, inc)
		if plan.pins[inc.name()] == nil && loadErrs[inc.name()] == nil {
			pin, err := s.plane.PinTable(ctx, inc.bucket, inc.table)
			if err != nil {
				loadErrs[inc.name()] = err
			} else {
				plan.pins[inc.name()] = pin
			}
		}
		inc.pin, inc.err = plan.pins[inc.name()], loadErrs[inc.name()]
		if inc.err != nil || begun.FullRefresh {
			continue
		}
		cp, ok := begun.Checkpoints[in.Name()]
		if !ok || cp.SnapshotID == 0 || s.isScratch(inc.bucket) && cp.Table != inc.name() {
			continue // nothing of the table was consumed
		}
		var unusable error
		if cp.TableUUID != inc.pin.UUID() {
			unusable = fmt.Errorf("the table was created again (it was %s with UUID %s, now it has %s)", cp.Table, cp.TableUUID, inc.pin.UUID())
		} else {
			unusable, inc.err = inc.pin.CheckIncrement(ctx, cp.SnapshotID)
		}
		switch {
		case inc.err != nil:
		case unusable == nil:
			inc.from = cp.SnapshotID
		case in.OnRewrite() == iospec.OnRewriteRebuild:
			log.Printf("input %q: %v: every input in read.mode new is read in full (read.onRewrite rebuild)", in.Name(), unusable)
			plan.refresh = true
		default:
			inc.err = s.rewriteError(inc, unusable)
		}
	}
	if plan.refresh {
		for _, inc := range plan.inputs {
			inc.from = 0
		}
	}
	return plan
}

// isScratch reports whether a preview reads the bucket in place of one that an
// earlier component writes: its tables are the preview's own, and a checkpoint
// says nothing about them. See preview.ScratchBucket.
func (s *ServerV2) isScratch(bucket string) bool {
	p := s.config.Preview
	return p != nil && len(p.ID) >= 8 && strings.HasPrefix(bucket, "pv-"+p.ID[:8])
}

func (s *ServerV2) rewriteError(inc *increment, reason error) error {
	pipeline := s.config.PipelineName
	if pipeline == "" { // a preview has none
		pipeline = "<pipeline>"
	}
	return status.Errorf(codes.FailedPrecondition,
		"input %q: the new rows of table %s cannot be told from those already read: %v. "+
			"Set read.onRewrite: rebuild to read the whole table again and replace the append outputs whenever this happens, "+
			"or forget what was read with `datuplet pipeline state %s --component %s --reset`: the next run then reads the whole table, and append outputs get all its rows again",
		inc.in.Name(), inc.name(), reason, pipeline, s.config.ComponentName)
}

func (p *incrementPlan) log() {
	for _, inc := range p.inputs {
		switch {
		case inc.err != nil:
			log.Printf("Warning: input %q cannot be read: %v", inc.in.Name(), inc.err)
		case inc.from == 0:
			log.Printf("input %q reads all of %s up to snapshot %d (full refresh: %v)", inc.in.Name(), inc.name(), inc.pin.SnapshotID(), p.refresh)
		default:
			log.Printf("input %q reads the rows of %s added after snapshot %d up to %d", inc.in.Name(), inc.name(), inc.from, inc.pin.SnapshotID())
		}
	}
}

// commitIncrements returns the inputs whose checkpoints the commit advances:
// those all of whose readers were read to the end, as the component acknowledged.
// One that was not opened keeps its checkpoint; one with a reader that was left
// early fails the commit, which would otherwise hold rows that the next run reads
// again. A table without a snapshot is a position too: a checkpoint of the table
// it replaced would make every run start over.
//
// When the component starts over, its append outputs become replace here: the
// inputs were read in full again, or a full refresh ignored the state the
// outputs were built from. The caller holds s.mu.
func (s *ServerV2) commitIncrements() ([]commitproto.InputRange, error) {
	refused := func(format string, args ...any) error {
		return status.Errorf(codes.FailedPrecondition, "nothing was committed: "+format, args...)
	}
	plan := s.increments.plan.Load()
	var ranges []commitproto.InputRange
	unread := "" // an input that was not opened
	for i := range s.config.Inputs {
		in := &s.config.Inputs[i]
		if in.ReadMode() != iospec.ReadModeNew {
			continue
		}
		var inc *increment
		if plan != nil {
			inc = plan.input(in.Name())
		}
		if inc == nil || len(inc.readers) == 0 {
			unread = in.Name()
			continue
		}
		for _, rs := range inc.readers {
			if !rs.acked {
				return nil, refused("input %q (read.mode new) was opened but not read to the end: every reader of it must be read until the end of data, which the SDK then acknowledges", in.Name())
			}
		}
		ranges = append(ranges, commitproto.InputRange{Name: in.Name(), Table: inc.name(), TableUUID: inc.pin.UUID(), FromSnapshotID: inc.from, ToSnapshotID: inc.pin.SnapshotID()})
	}
	refresh := plan != nil && plan.refresh || plan == nil && unread != "" && s.begun != nil && s.begun.FullRefresh
	if !refresh && !s.refreshesState() {
		return ranges, nil
	}
	for _, t := range s.outputs {
		if t.mode != icebergjob.WriteModeAppend {
			continue
		}
		if unread != "" {
			return nil, refused("the component starts over, so its append output %s.%s is replaced, but it did not read input %q (read.mode new), whose earlier rows would be lost", t.bucket, t.table, unread)
		}
		log.Printf("table=%s.%s is replaced, not appended to: the component starts over", t.bucket, t.table)
		t.mode, t.rebuilt = icebergjob.WriteModeFullLoad, true
	}
	return ranges, nil
}

// checkSoleWriter fails if an append output that the component replaces, because
// it starts over, has rows of another writer: nothing would write those again.
// It sees the commits that the table still has snapshots of.
func (s *ServerV2) checkSoleWriter(ctx context.Context, outputs []*outputTable, intent *commitproto.Intent) error {
	for _, t := range outputs {
		name := t.bucket + "." + t.table
		if !t.rebuilt || !slices.ContainsFunc(intent.Tables, func(in commitproto.TableIntent) bool { return in.Name() == name }) {
			continue
		}
		pin, err := s.plane.PinTable(ctx, t.bucket, t.table)
		if err != nil {
			return status.Errorf(codes.Unavailable, "nothing was committed: load table %s to see who wrote it: %v", name, err)
		}
		if other := pin.OtherWriter(s.config.PipelineName, s.config.ComponentName); other != "" {
			return status.Errorf(codes.FailedPrecondition,
				"nothing was committed: the component starts over, which replaces its append output %s, but the table also has rows of %s, which would be lost. "+
					"Let only one component write an output that can be rebuilt; if these rows may go, run once with write.mode: replace on it", name, other)
		}
	}
	return nil
}
