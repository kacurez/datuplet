package datagateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// Commit is the barrier of the write session: nothing is committed to the
// catalog before it. It ends the session for writes, requires every writer to
// be closed with all its chunks, and only then makes one commit per table and
// waits for all of them. It succeeds only when every one is known to have.
//
// Tables are committed independently: when one fails, the response tells which
// were committed. After success a repeated Commit returns the same response;
// after a failure it is refused.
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
	jobs, err := s.commitJobs(ctx)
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

	resp, outcome := commitResponse(outputs, s.runCommits(ctx, jobs))

	s.mu.Lock()
	defer s.mu.Unlock()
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

// commitJobs validates every writer and returns the commit of each table that
// needs one. An error means nothing may be committed. The caller holds s.mu,
// under which chunks and closes are admitted: a closed writer without an error
// has no chunk in progress and gets no further one.
func (s *ServerV2) commitJobs(ctx context.Context) ([]CommitJob, error) {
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

	var jobs []CommitJob
	for _, t := range s.outputs {
		job, ok, err := t.commitJob()
		if err != nil {
			return nil, err
		}
		if ok {
			job.RunID, job.Component = s.config.GetRunID(), s.config.ComponentName
			jobs = append(jobs, job)
		}
	}
	return jobs, nil
}

// commitJob merges the files of the table's writers into one commit. ok is
// false when there is nothing to commit: no rows, unless a replace empties an
// existing table. The writers, also those without files, must have written for
// one layout; the job carries it when an output declares a part of it, and
// otherwise the spec id of the files.
func (t *outputTable) commitJob() (job CommitJob, ok bool, err error) {
	job = CommitJob{Namespace: t.bucket, Table: t.table, Mode: t.mode}
	changed := func() (CommitJob, bool, error) {
		return job, false, status.Errorf(codes.FailedPrecondition, "nothing was committed: the layout of table %s.%s changed while it was written: its writers wrote for different ones; run it again", t.bucket, t.table)
	}
	exists, seen := false, false
	var files []WrittenFile
	var layout *icebergjob.Layout
	for _, ws := range t.writers {
		if ws.basePath == "" && len(ws.files) == 0 { // the table does not exist for it
			continue
		}
		if !seen {
			layout, seen = ws.layout, true
		} else if layout, ok = layout.Merge(ws.layout); !ok {
			return changed()
		}
		for _, f := range ws.files {
			if ws.layout != nil && f.SpecID != ws.layout.PartitionSpec.ID() {
				return changed()
			}
		}
		exists = exists || ws.basePath != ""
		files = append(files, ws.files...)
	}
	if layout != nil && (layout.DeclaresSpec || layout.DeclaresOrder) {
		job.Partition = &icebergjob.PartitionedFiles{SpecID: layout.PartitionSpec.ID(), Layout: layout}
	}
	if len(files) == 0 {
		if !exists {
			log.Printf("table=%s.%s closed without rows and without a schema: the table does not exist and is not created", t.bucket, t.table)
		}
		return job, exists && t.mode == icebergjob.WriteModeFullLoad, nil
	}
	first := files[0]
	sorted := slices.ContainsFunc(files, func(f WrittenFile) bool { return f.SortOrderID != 0 })
	perFile := job.Partition != nil || first.Partition != nil || sorted
	if job.Partition == nil {
		job.Partition = &icebergjob.PartitionedFiles{SpecID: first.SpecID}
	}
	for _, f := range files {
		if f.SpecID != first.SpecID || (f.Partition == nil) != (first.Partition == nil) {
			return changed()
		}
		job.DataPaths = append(job.DataPaths, f.Path)
		if perFile {
			job.Partition.Tuples = append(job.Partition.Tuples, f.Partition)
			if sorted {
				job.Partition.SortOrderIDs = append(job.Partition.SortOrderIDs, f.SortOrderID)
			}
		}
	}
	return job, true, nil
}

// runCommits runs jobs in the pool. Without one (tests) every job succeeds.
func (s *ServerV2) runCommits(ctx context.Context, jobs []CommitJob) []CommitResult {
	if s.commitPool != nil {
		return s.commitPool.Run(ctx, jobs)
	}
	results := make([]CommitResult, len(jobs))
	for i, j := range jobs {
		results[i] = CommitResult{Namespace: j.Namespace, Table: j.Table, DataFilesAdded: len(j.DataPaths)}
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
