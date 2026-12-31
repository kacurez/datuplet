package datagateway

import (
	"context"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// Commit is the session-level barrier. CloseWriter already dispatches the
// commit of a writer with files to the pool; Commit dispatches the rest (empty
// replaces, append writers left open), drains the pool and reconciles results.
//
// When a writer lost a chunk or was abandoned, or ctx is cancelled, nothing
// more is dispatched and the Commit fails. A commit whose result is missing is
// a failure, never SKIPPED. A failed Commit is final for the process.
func (s *ServerV2) Commit(ctx context.Context, req *pb.CommitRequest) (*pb.CommitResponse, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if s.commitFailure != "" {
		return &pb.CommitResponse{Error: "an earlier Commit failed: " + s.commitFailure}, nil
	}
	runID := s.config.GetRunID()

	// Snapshot the writer map under lock; release before any I/O so we
	// don't hold s.mu across storage calls.
	s.mu.Lock()
	expected := make(map[string]*writerState, len(s.writers))
	sweepList := make([]*writerState, 0, len(s.writers))
	refused := make(map[string]error)
	var abandoned []TableWriter
	for id, ws := range s.writers {
		expected[id] = ws
		if err := ws.notCommittable(); err != nil {
			refused[id] = err
			log.Printf("ERROR: writer=%s table=%s.%s is not committed: %v", id, ws.bucket, ws.table, err)
			if ws.tw != nil {
				abandoned = append(abandoned, ws.tw)
			}
		} else if !ws.committed {
			sweepList = append(sweepList, ws)
		}
	}
	s.mu.Unlock()
	for _, tw := range abandoned {
		tw.Abort() // a no-op for a closed one
	}

	// Close every writer before dispatching any, so that one failure leaves
	// all of them uncommitted.
	var sweepErr error
	if len(refused) > 0 {
		sweepErr = fmt.Errorf("%d writer(s) failed or were not closed; no pending table was committed", len(refused))
	}
	for _, ws := range sweepList {
		if sweepErr != nil {
			break
		}
		if _, err := s.closeTableWriter(ctx, ws); err != nil {
			sweepErr = fmt.Errorf("sweep close %s.%s: %w", ws.bucket, ws.table, err)
		}
	}
	for _, ws := range sweepList {
		if sweepErr != nil {
			break
		}
		sweepErr = s.finalizeAndDispatch(ctx, ws, runID)
	}

	// Block until all dispatched commits finish.
	var poolResults []CommitResult
	if s.commitPool != nil {
		poolResults = s.commitPool.Wait(ctx)
	}

	// Build response table results from pool outcomes.
	bucketTables := make(map[string][]*pb.TableCommitResult)
	seen := make(map[string]bool)
	allSuccess := sweepErr == nil

	for _, r := range poolResults {
		seen[r.WriterID] = true
		tcr := &pb.TableCommitResult{Table: r.Table, Bucket: r.Namespace}
		switch {
		case r.Err != nil:
			tcr.Status = pb.TableCommitResult_STATUS_FAILED
			tcr.Error = r.Err.Error()
			allSuccess = false
			// Log gateway-side as well as returning it. The RPC response
			// is the component's only copy, and a component that drops it
			// (or dies before printing it) would otherwise leave no trace
			// of WHY the commit failed anywhere in the pod's logs.
			log.Printf("ERROR: commit failed for %s.%s (writer=%s): %v",
				r.Namespace, r.Table, r.WriterID, r.Err)
		case refused[r.WriterID] != nil:
			// Committed at CloseWriter, then sent more rows.
			tcr.Status = pb.TableCommitResult_STATUS_FAILED
			tcr.Error = refused[r.WriterID].Error()
		case r.DataFilesAdded == 0 && r.SnapshotIDAfter == "":
			tcr.Status = pb.TableCommitResult_STATUS_SKIPPED
			// A skipped table is indistinguishable from a committed one in an
			// unlogged run, which reads as "data was written" when none was.
			log.Printf("commit skipped for %s.%s (writer=%s): no data files, and the table is already empty",
				r.Namespace, r.Table, r.WriterID)
		default:
			tcr.Status = pb.TableCommitResult_STATUS_COMMITTED
			tcr.FilesAdded = int32(r.DataFilesAdded)
			if ws, ok := expected[r.WriterID]; ok {
				tcr.RowsAdded = writerRowsWritten(ws)
			}
			// Close the lifecycle that "dispatched inline commit" opens.
			// Without this, committed / skipped / still-in-flight are
			// indistinguishable in the gateway log.
			idem := ""
			if r.IdempotencyHit {
				idem = " (idempotency hit — already committed)"
			}
			log.Printf("commit ok for %s.%s (writer=%s): files=%d rows=%d snapshot=%s→%s duration=%s%s",
				r.Namespace, r.Table, r.WriterID, r.DataFilesAdded, tcr.RowsAdded,
				snapshotOrNone(r.SnapshotIDBefore), snapshotOrNone(r.SnapshotIDAfter),
				r.Duration.Round(time.Millisecond), idem)
		}
		bucketTables[r.Namespace] = append(bucketTables[r.Namespace], tcr)
	}

	// Reconciliation: handle writers not in the pool results. In nil-pool
	// (test) mode no commit is dispatched, so a claimed writer with files is
	// COMMITTED. In pool mode only a writer with nothing to commit is SKIPPED.
	//
	// One session per sidecar: the writers map is cleared, so the next Commit
	// finds none.
	s.mu.Lock()
	for id, ws := range expected {
		if seen[id] {
			continue
		}
		tcr := &pb.TableCommitResult{Table: ws.table, Bucket: ws.bucket}
		switch {
		case refused[id] != nil:
			tcr.Status = pb.TableCommitResult_STATUS_FAILED
			tcr.Error = refused[id].Error()
		case s.commitPool == nil && ws.committed && writerProducedFiles(ws):
			tcr.Status = pb.TableCommitResult_STATUS_COMMITTED
			tcr.RowsAdded = writerRowsWritten(ws)
		case s.commitPool == nil && ws.committed, ws.closed && !ws.needsCommit():
			tcr.Status = pb.TableCommitResult_STATUS_SKIPPED
		case !ws.committed:
			tcr.Status = pb.TableCommitResult_STATUS_FAILED
			tcr.Error = "not committed: the Commit failed before this table"
		default:
			tcr.Status = pb.TableCommitResult_STATUS_FAILED
			tcr.Error = "the commit was not dispatched, or its outcome is unknown"
		}
		if tcr.Status == pb.TableCommitResult_STATUS_FAILED {
			allSuccess = false
		}
		bucketTables[ws.bucket] = append(bucketTables[ws.bucket], tcr)
	}
	s.writers = make(map[string]*writerState)
	s.mu.Unlock()

	// Build bucket-level results.
	buckets := make([]*pb.BucketCommitResult, 0, len(bucketTables))
	for bucket, tables := range bucketTables {
		st := pb.BucketCommitResult_STATUS_COMMITTED
		for _, t := range tables {
			if t.Status == pb.TableCommitResult_STATUS_FAILED {
				st = pb.BucketCommitResult_STATUS_FAILED
				break
			}
		}
		buckets = append(buckets, &pb.BucketCommitResult{Bucket: bucket, Status: st, Tables: tables})
	}

	// Surface sweepErr to the caller as well as logging it. It sets
	// allSuccess=false, so without it in the response the component sees a
	// failed commit carrying no per-table error to explain it.
	resp := &pb.CommitResponse{Success: allSuccess, Buckets: buckets}
	if sweepErr != nil {
		log.Printf("ERROR: commit sweep error: %v", sweepErr)
		resp.Error = sweepErr.Error()
	}
	if !allSuccess {
		s.commitFailure = "its response names the tables"
		if resp.Error != "" {
			s.commitFailure = resp.Error
		}
		if err := ctx.Err(); err != nil {
			s.commitFailure = fmt.Sprintf("%v; tables may or may not be committed", err)
			return nil, status.Errorf(status.FromContextError(err).Code(), "commit: %s", s.commitFailure)
		}
	}
	return resp, nil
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

// writerProducedFiles reports whether the writer wrote any parquet files.
func writerProducedFiles(ws *writerState) bool {
	return len(ws.files) > 0
}

// writerRowsWritten sums the row counts across every parquet file the writer
// produced — the number of rows the commit actually persisted. Reporting-only:
// surfaced as TableCommitResult.RowsAdded so the gateway log and component
// status message read honestly. The iceberg commit itself works by file path
// and never sees a row count.
func writerRowsWritten(ws *writerState) int64 {
	var rows int64
	for _, f := range ws.files {
		rows += f.Rows
	}
	return rows
}
