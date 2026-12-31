package datagateway

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// Commit is the barrier of the write session: nothing is committed to the
// catalog before it. It ends the session for writes, requires every writer to
// be closed with all its chunks, and only then has pipeline-api record what to
// commit, makes one commit per table and waits for all of them. It succeeds only
// when every one is known to have and pipeline-api has recorded that.
//
// Nothing is committed unless the record was made. Once it is, it is carried
// out, by this gateway or by the next one of the component. Tables are committed
// independently: when one fails, the response tells which were committed. After
// success a repeated Commit returns the same response; after a failure it is
// refused.
func (s *ServerV2) Commit(ctx context.Context, _ *pb.CommitRequest) (*pb.CommitResponse, error) {
	s.mu.Lock()
	if s.session == sessionCommitted {
		defer s.mu.Unlock()
		return s.commitResult, nil
	}
	if err := s.refusal(); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	intent, err := s.commitIntent(ctx)
	if err != nil {
		s.failSession(status.Convert(err).Message())
		unfinished := s.unfinishedWriters()
		s.mu.Unlock()
		abortWriters(unfinished)
		return nil, err
	}
	s.session = sessionCommitting
	outputs := s.outputs // read-only from here on
	s.mu.Unlock()

	resp, outcome, err := s.carryOut(ctx, outputs, intent)

	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.failSession(status.Convert(err).Message())
		return nil, err
	}
	if ctx.Err() != nil {
		err := commitCancelled(ctx.Err(), outcome)
		s.failSession(status.Convert(err).Message())
		return nil, err
	}
	// The pool is cancelled with the run, and a commit in flight then may
	// still have landed.
	if s.cancelled || s.commitPool != nil && s.commitPool.ctx.Err() != nil {
		resp.Success, resp.Error = false, "run cancelled; "+outcome
	}
	if resp.Success {
		s.session, s.commitResult = sessionCommitted, resp
	} else {
		s.failSession(resp.Error)
	}
	return resp, nil
}

// failSession ends the session as failed. The caller holds s.mu. No plane
// writer is published after it (see ensureTableWriter) and the chunks in
// progress are aborted; the caller aborts the
// unfinishedWriters, which nothing else would end before shutdown.
func (s *ServerV2) failSession(reason string) {
	s.session, s.commitFailure = sessionFailed, reason
	s.stopWrites(s.refusal())
	log.Printf("ERROR: the session Commit failed: %s", reason)
}

func commitCancelled(err error, outcome string) error {
	return status.Errorf(status.FromContextError(err).Code(), "commit: %v; %s", err, outcome)
}

// commitIntent validates every writer and returns the commit of the session,
// with the tables that need one. An error means nothing may be committed. The
// caller holds s.mu, under which chunks and closes are admitted: a closed
// writer without an error has no chunk in progress and gets no further one.
func (s *ServerV2) commitIntent(ctx context.Context) (*commitproto.Intent, error) {
	if err := ctx.Err(); err != nil {
		return nil, commitCancelled(err, "nothing was committed")
	}
	if s.cancelled {
		return nil, commitCancelled(context.Canceled, "the run is cancelled; nothing was committed")
	}
	var refused []string
	for _, t := range s.outputs {
		for _, ws := range t.writers {
			switch {
			case ws.err != nil:
				refused = append(refused, fmt.Sprintf("table %s.%s: %v", t.bucket, t.table, ws.err))
			case !ws.closed:
				refused = append(refused, fmt.Sprintf("table %s.%s: a writer was not closed", t.bucket, t.table))
			}
		}
	}
	if len(refused) > 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "nothing was committed: %s", strings.Join(refused, "; "))
	}

	inputs, err := s.commitIncrements()
	if err != nil {
		return nil, err
	}
	state, err := s.intentState()
	if err != nil {
		return nil, err
	}
	intent := &commitproto.Intent{Inputs: inputs, State: state}
	for _, t := range s.outputs {
		table, ok, err := t.intent()
		if err != nil {
			return nil, err
		}
		if ok {
			intent.Tables = append(intent.Tables, table)
		}
	}
	return intent, nil
}

// intent merges the files of the table's writers into one commit. ok is
// false when there is nothing to commit: no rows, unless a replace empties an
// existing table. The writers, also those without files, must have written for
// one table, one schema and one layout, which the intent carries.
func (t *outputTable) intent() (in commitproto.TableIntent, ok bool, err error) {
	changed := func(what string) (commitproto.TableIntent, bool, error) {
		return in, false, status.Errorf(codes.FailedPrecondition, "nothing was committed: %s table %s.%s changed while it was written: its writers wrote for different ones; run it again", what, t.bucket, t.table)
	}
	var first *writerState // that found the table
	var files []WrittenFile
	var layout *icebergjob.Layout
	exists := false
	for _, ws := range t.writers {
		if ws.basePath == "" && len(ws.files) == 0 { // the table does not exist for it
			continue
		}
		if first == nil {
			first, layout = ws, ws.layout
		} else if ws.tableUUID != first.tableUUID {
			return changed("the")
		} else if ws.schemaID() != first.schemaID() {
			return changed("the schema of")
		} else if layout, ok = layout.Merge(ws.layout); !ok {
			return changed("the layout of")
		}
		for _, f := range ws.files {
			if ws.layout != nil && f.SpecID != ws.layout.PartitionSpec.ID() {
				return changed("the layout of")
			}
		}
		exists = exists || ws.basePath != ""
		files = append(files, ws.files...)
	}
	if len(files) == 0 && (!exists || t.mode != icebergjob.WriteModeFullLoad) {
		if !exists {
			log.Printf("table=%s.%s closed without rows and without a schema: the table does not exist and is not created", t.bucket, t.table)
		}
		return in, false, nil
	}
	if in, err = intentTable(t, first, layout); err == nil {
		for _, f := range files {
			if f.SpecID != files[0].SpecID || (f.Partition == nil) != (files[0].Partition == nil) {
				return changed("the layout of")
			}
			var file commitproto.File
			if file, err = intentFile(f, first.tableSchema, first.partSpec); err != nil {
				break
			}
			in.Files = append(in.Files, file)
		}
	}
	if err != nil {
		return in, false, status.Errorf(codes.FailedPrecondition, "nothing was committed: table %s.%s: %v", t.bucket, t.table, err)
	}
	return in, true, nil
}

// carryOut has the intent recorded, commits its tables and reports the end to
// pipeline-api. An error means that nothing was committed by this gateway. A
// preview only commits, to its scratch tables: nothing carries it out later.
func (s *ServerV2) carryOut(ctx context.Context, outputs []*outputTable, intent *commitproto.Intent) (*pb.CommitResponse, string, error) {
	preview := s.config.Preview != nil
	if !preview {
		if err := s.checkSoleWriter(ctx, outputs, intent); err != nil {
			return nil, "", err
		}
	}
	if err := s.addKeyFiles(ctx, outputs, intent); err != nil {
		return nil, "", err
	}
	prepared := &commitproto.PreparedIntent{IntentID: uuid.New(), Intent: *intent}
	if !preview {
		if err := intent.Validate(); err != nil {
			return nil, "", status.Errorf(codes.FailedPrecondition, "nothing was committed: %v", err)
		}
		stored, err := s.protocol.Prepare(ctx, commitproto.PrepareRequest{Epoch: s.begun.Epoch, Intent: intent})
		if err != nil {
			return nil, "", prepareFailure(ctx, err)
		}
		prepared.IntentID, prepared.Epoch = stored.IntentID, stored.Epoch
		log.Printf("commit %s is recorded: %d tables, %d inputs", prepared.IntentID, len(intent.Tables), len(intent.Inputs))
	}
	jobs, err := s.preparedJobs(prepared, prepared.Epoch, s.config.GetRunID())
	if err != nil { // the intent was just made here: a bug
		return nil, "", status.Errorf(codes.Internal, "commit %s: %v", prepared.IntentID, err)
	}
	results := s.runCommits(ctx, jobs)
	resp, outcome := commitResponse(outputs, results)
	if !preview {
		if err := s.resolve(ctx, s.begun.Epoch, prepared, jobs, results); err != nil {
			resp.Success = false
			resp.Error = outcome + "; " + err.Error()
			outcome = resp.Error
		}
	}
	return resp, outcome, nil
}

// prepareFailure maps a failed prepare to the status of the Commit.
func prepareFailure(ctx context.Context, err error) error {
	const maybe = "nothing is committed yet, but the commit may have been recorded: then the next attempt or run of this component carries it out"
	switch {
	case ctx.Err() != nil:
		return commitCancelled(ctx.Err(), maybe)
	case errors.Is(err, errNoAnswer):
		return status.Errorf(codes.Unavailable, "%v; %s", err, maybe)
	case commitproto.KindOf(err) == commitproto.KindInvalidRequest:
		return status.Errorf(codes.FailedPrecondition, "nothing was committed: %v", err)
	}
	return status.Errorf(codes.Aborted, "nothing was committed: %v", err)
}

// resolveTimeout bounds the report of a commit that ended. It does not end with
// the Commit call: the tables are committed whether the component waits or not.
const resolveTimeout = 2 * time.Minute

// resolve tells pipeline-api how the commits of p ended: complete when all are
// made, block when one cannot be made at all. Otherwise, such as when an outcome
// is not known, p stays recorded and is carried out later. The error, nil when p
// is complete, says what becomes of it.
func (s *ServerV2) resolve(ctx context.Context, epoch int64, p *commitproto.PreparedIntent, jobs []CommitJob, results []CommitResult) error {
	stopped := ctx.Err() != nil || s.isCancelled() || s.commitPool != nil && s.commitPool.ctx.Err() != nil
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resolveTimeout)
	defer cancel()

	var failed, final error
	tables := make([]commitproto.TableResult, len(results))
	for i, r := range results {
		if r.Err != nil {
			err := fmt.Errorf("table %s.%s: %w", r.Namespace, r.Table, r.Err)
			failed = cmp.Or(failed, err)
			if icebergjob.IsNotApplicable(r.Err) && !errors.Is(r.Err, errCommitUnknown) {
				final = cmp.Or(final, err)
			}
			continue
		}
		snapshot, _ := strconv.ParseInt(r.SnapshotIDAfter, 10, 64)
		tables[i] = commitproto.TableResult{Table: r.Namespace + "." + r.Table, SnapshotID: snapshot, Files: int64(r.DataFilesAdded), Rows: jobs[i].Rows}
	}
	const later = "the next attempt or run of this component carries out commit"
	switch {
	case failed == nil:
		if err := s.protocol.Complete(ctx, commitproto.CompleteRequest{Epoch: epoch, IntentID: p.IntentID, Tables: tables}); err != nil {
			return fmt.Errorf("the end of the commit was not recorded: %w; %s %s, which finds the tables committed", err, later, p.IntentID)
		}
		return nil
	// A cancelled run has lost its grants, and to it a table can look dropped.
	case final != nil && !stopped:
		if err := s.protocol.Block(ctx, commitproto.BlockRequest{Epoch: epoch, IntentID: p.IntentID, Reason: final.Error()}); err != nil {
			return fmt.Errorf("commit %s cannot be carried out (%w), which was not recorded: %w", p.IntentID, final, err)
		}
		return bootUserError(fmt.Errorf("commit %s cannot be carried out; %s", p.IntentID, s.abandonHint()))
	}
	return fmt.Errorf("%s %s", later, p.IntentID)
}

// preparedJobs returns the commits of p, which runID prepared, for this gateway
// to make under epoch.
func (s *ServerV2) preparedJobs(p *commitproto.PreparedIntent, epoch int64, runID string) ([]CommitJob, error) {
	jobs, err := commitJobs(p)
	for i := range jobs {
		jobs[i].Props = s.snapshotProps(p, i, runID)
		if s.config.Preview == nil { // a preview's is not recorded
			jobs[i].Before = func(ctx context.Context) error { return s.stillPrepared(ctx, epoch, p.IntentID) }
		}
	}
	return jobs, err
}

// snapshotProps are the summary entries of the snapshot of p's i-th table: who
// made it, for which run and from what. runID is the run that prepared p; what
// the run token says is about this gateway's run.
func (s *ServerV2) snapshotProps(p *commitproto.PreparedIntent, i int, runID string) iceberg.Properties {
	props := iceberg.Properties{}
	maps.Copy(props, s.auditProps)
	if run := s.config.GetRunID(); run != runID {
		delete(props, "datuplet.actor")
		delete(props, "datuplet.run-mode")
		props["datuplet.recovered-by"] = run
	}
	props["datuplet.run-id"] = runID
	props["datuplet.component"] = s.config.ComponentName
	props["datuplet.write-mode"] = p.Intent.Tables[i].Mode
	props["datuplet.intent-id"] = p.IntentID.String()
	if s.config.PipelineName != "" {
		props["datuplet.pipeline"] = s.config.PipelineName
	}
	if len(p.Intent.Inputs) > 0 {
		if inputs, err := json.Marshal(p.Intent.Inputs); err == nil {
			props["datuplet.inputs"] = string(inputs)
		}
	}
	return props
}

// runCommits runs jobs in the pool. Without one every job fails, except with a
// LocalDataDir, which only tests can set: there is no catalog to commit to.
func (s *ServerV2) runCommits(ctx context.Context, jobs []CommitJob) []CommitResult {
	if s.commitPool != nil {
		return s.commitPool.Run(ctx, jobs)
	}
	results := make([]CommitResult, len(jobs))
	for i, j := range jobs {
		if s.config.LocalDataDir == "" {
			results[i] = CommitResult{Namespace: j.Namespace, Table: j.Table, Err: errors.New("the gateway has no catalog to commit to")}
			continue
		}
		results[i] = CommitResult{Namespace: j.Namespace, Table: j.Table, DataFilesAdded: len(j.DataPaths), SnapshotIDAfter: "1"}
	}
	return results
}

// commitResponse reports every table of the session: those in results, which
// has one per job, as they ended; the others had nothing to commit and are
// SKIPPED. outcome tells which tables are committed; it is the response's error
// if one failed.
func commitResponse(outputs []*outputTable, results []CommitResult) (resp *pb.CommitResponse, outcome string) {
	resp = &pb.CommitResponse{Success: true}
	ended := make(map[[2]string]CommitResult, len(results))
	for _, r := range results {
		ended[[2]string{r.Namespace, r.Table}] = r
	}
	buckets := make(map[string]*pb.BucketCommitResult)
	var committed, failed []string
	for _, t := range outputs {
		r := ended[[2]string{t.bucket, t.table}]
		tcr := tableResult(t, r)
		b := buckets[t.bucket]
		if b == nil {
			b = &pb.BucketCommitResult{Bucket: t.bucket, Status: pb.BucketCommitResult_STATUS_COMMITTED}
			buckets[t.bucket] = b
			resp.Buckets = append(resp.Buckets, b)
		}
		b.Tables = append(b.Tables, tcr)
		switch tcr.Status {
		case pb.TableCommitResult_STATUS_COMMITTED:
			committed = append(committed, t.bucket+"."+t.table)
		case pb.TableCommitResult_STATUS_FAILED:
			name := t.bucket + "." + t.table
			if errors.Is(r.Err, errCommitUnknown) {
				name += " (outcome unknown)"
			}
			failed = append(failed, name)
			b.Status = pb.BucketCommitResult_STATUS_FAILED
			resp.Success = false
		}
	}
	if len(failed) > 0 {
		done := "no other table was committed"
		if len(committed) > 0 {
			done = "already committed: " + strings.Join(committed, ", ")
		}
		resp.Error = fmt.Sprintf("commit failed for %s; %s", strings.Join(failed, ", "), done)
		return resp, resp.Error
	}
	if len(committed) > 0 {
		return resp, "tables committed: " + strings.Join(committed, ", ")
	}
	return resp, "no table was committed"
}

// tableResult reports, and logs, the outcome r of t's commit. The log matters:
// the RPC response is the component's only copy, and a component that dies
// before printing it leaves no other trace.
func tableResult(t *outputTable, r CommitResult) *pb.TableCommitResult {
	tcr := &pb.TableCommitResult{Table: t.table, Bucket: t.bucket}
	switch {
	case r.Err != nil:
		tcr.Status = pb.TableCommitResult_STATUS_FAILED
		tcr.Error = r.Err.Error()
		log.Printf("ERROR: commit failed for %s.%s: %v", t.bucket, t.table, r.Err)
	case r.DataFilesAdded == 0 && r.SnapshotIDAfter == "" && !r.LayoutChanged:
		tcr.Status = pb.TableCommitResult_STATUS_SKIPPED
		log.Printf("commit skipped for %s.%s (mode=%s): no rows were written and there is nothing to empty", t.bucket, t.table, t.mode)
	default:
		tcr.Status = pb.TableCommitResult_STATUS_COMMITTED
		tcr.FilesAdded = int32(r.DataFilesAdded)
		tcr.SnapshotId, _ = strconv.ParseInt(r.SnapshotIDAfter, 10, 64)
		for _, ws := range t.writers {
			for _, f := range ws.files {
				tcr.RowsAdded += f.Rows
			}
		}
		note := ""
		if r.IdempotencyHit {
			note = " (idempotency hit — already committed)"
		}
		if r.LayoutChanged {
			note += " (layout changed)"
		}
		log.Printf("commit ok for %s.%s: mode=%s writers=%d files=%d rows=%d snapshot=%s→%s duration=%s%s",
			t.bucket, t.table, t.mode, len(t.writers), r.DataFilesAdded, tcr.RowsAdded,
			snapshotOrNone(r.SnapshotIDBefore), snapshotOrNone(r.SnapshotIDAfter), r.Duration.Round(time.Millisecond), note)
	}
	return tcr
}

// snapshotOrNone renders an empty snapshot id as "none" so the
// before→after transition in the commit log reads unambiguously on a
// first-ever commit (where "before" is legitimately absent).
func snapshotOrNone(id string) string {
	if id == "" {
		return "none"
	}
	return id
}
