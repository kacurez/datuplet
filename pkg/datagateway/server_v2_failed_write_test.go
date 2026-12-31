package datagateway

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// tableStatuses maps bucket.table to its status in a Commit response.
func tableStatuses(resp *pb.CommitResponse) map[string]pb.TableCommitResult_Status {
	out := map[string]pb.TableCommitResult_Status{}
	for _, b := range resp.GetBuckets() {
		for _, r := range b.Tables {
			out[r.Bucket+"."+r.Table] = r.Status
		}
	}
	return out
}

// chunkWriters are the two write endpoints; each reports whether the gateway
// accepted the chunk.
var chunkWriters = map[string]func(s *ServerV2, writerID string, data []byte) bool{
	"grpc": func(s *ServerV2, writerID string, data []byte) bool {
		_, err := s.WriteChunk(context.Background(), &pb.WriteChunkRequest{WriterId: writerID, Data: data})
		return err == nil
	},
	"http": func(s *ServerV2, writerID string, data []byte) bool {
		return httpWrite(s, writerID, data).Code == http.StatusOK
	},
}

// A writer with a rejected chunk, or one never closed, fails the Commit, and
// nothing that was still pending is committed: not its own rows, not the
// empty replace of another table.
func TestCommitFailsForFailedOrAbandonedWriter(t *testing.T) {
	good, bad := "good", "bad"
	tests := []struct {
		name   string
		chunks []string
		close  bool
	}{
		{"malformed first chunk, not closed", []string{bad}, false},
		{"malformed first chunk, then closed", []string{bad}, true},
		{"never written, never closed", nil, false},
		{"rows, never closed", []string{good}, false},
		{"failed chunk after good ones, not closed", []string{good, bad}, false},
		{"failed chunk after good ones, then closed", []string{good, bad}, true},
		{"good chunk after a failed one, then closed", []string{bad, good}, true},
	}
	outputs := map[string]iospec.Output{
		"replace": {Table: "raw.orders"},
		"replace_partitions": {Table: "raw.orders", Write: &iospec.Write{Mode: "replace_partitions"},
			PartitionBy: []iospec.PartitionField{{Column: "id"}}},
	}
	for mode, out := range outputs {
		for endpoint, write := range chunkWriters {
			for _, tc := range tests {
				t.Run(mode+"/"+endpoint+"/"+tc.name, func(t *testing.T) {
					ctx := context.Background()
					s, _ := newWriteTestServer(t, &Config{Outputs: []iospec.Output{out, {Table: "raw.other"}}})
					commits := recordCommits(s)
					id := openIPCWriter(t, s, "orders")
					openClose(t, s, "other")
					for _, c := range tc.chunks {
						data := []byte("not an ipc stream")
						if c == good {
							data = ipcPayload(t, rowCapBatch(t, 2))
						}
						if ok := write(s, id, data); ok != (c == good) {
							t.Fatalf("%s chunk accepted = %v", c, ok)
						}
					}
					if tc.close {
						if _, err := s.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: id}); err == nil {
							t.Error("CloseWriter after a failed chunk succeeded")
						}
					}
					resp, err := s.Commit(ctx, &pb.CommitRequest{})
					if err != nil {
						t.Fatal(err)
					}
					if st := tableStatuses(resp); resp.Success || resp.Error == "" ||
						st["raw.orders"] != pb.TableCommitResult_STATUS_FAILED || st["raw.other"] != pb.TableCommitResult_STATUS_FAILED {
						t.Errorf("Commit = %+v, want both tables FAILED", resp)
					}
					if resp, err := s.Commit(ctx, &pb.CommitRequest{}); err != nil || resp.Success {
						t.Errorf("repeated Commit = %+v, %v; want the same failure", resp, err)
					}
					if got := commits(); len(got) != 0 {
						t.Errorf("commits = %q, want none", got)
					}
				})
			}
		}
	}
}

// An append writer left open is closed by Commit, unless a chunk failed.
func TestCommitClosesAppendWriter(t *testing.T) {
	for _, failed := range []bool{false, true} {
		s, _ := newWriteTestServer(t, &Config{})
		commits := recordCommits(s)
		id := openIPCWriter(t, s, "log")
		if !chunkWriters["grpc"](s, id, ipcPayload(t, rowCapBatch(t, 2))) {
			t.Fatal("chunk rejected")
		}
		if failed && chunkWriters["grpc"](s, id, []byte("x")) {
			t.Fatal("malformed chunk accepted")
		}
		resp, err := s.Commit(context.Background(), &pb.CommitRequest{})
		if err != nil || resp.Success == failed {
			t.Errorf("failed chunk %v: Commit = %+v, %v", failed, resp, err)
		}
		if n := len(commits()); (n == 0) != failed {
			t.Errorf("failed chunk %v: %d commits", failed, n)
		}
	}
}

// Rows sent to a closed writer are refused and fail the Commit.
func TestWriteAfterCloseFailsCommit(t *testing.T) {
	ctx := context.Background()
	s, _ := newWriteTestServer(t, &Config{Outputs: []iospec.Output{{Table: "raw.orders"}}})
	commits := recordCommits(s)
	id := openIPCWriter(t, s, "orders")
	if _, err := s.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: id}); err != nil {
		t.Fatal(err)
	}
	if chunkWriters["grpc"](s, id, ipcPayload(t, rowCapBatch(t, 2))) {
		t.Error("write to a closed writer accepted")
	}
	if resp, err := s.Commit(ctx, &pb.CommitRequest{}); err != nil || resp.Success {
		t.Errorf("Commit = %+v, %v; want failure", resp, err)
	}
	if got := commits(); len(got) != 0 {
		t.Errorf("commits = %q, want none", got)
	}
}

// A chunk still being processed keeps its writer from being closed and
// committed.
func TestCommitDuringWriteFails(t *testing.T) {
	ctx := context.Background()
	s, _ := newWriteTestServer(t, &Config{Outputs: []iospec.Output{{Table: "raw.orders"}}})
	commits := recordCommits(s)
	id := openIPCWriter(t, s, "orders")
	_, err := s.trackWrite(s.writers[id], func() (*pb.WriteChunkResponse, error) {
		if _, err := s.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: id}); err == nil {
			t.Error("CloseWriter during a write succeeded")
		}
		if resp, err := s.Commit(ctx, &pb.CommitRequest{}); err != nil || resp.Success {
			t.Errorf("Commit = %+v, %v; want failure", resp, err)
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := commits(); len(got) != 0 {
		t.Errorf("commits = %q, want none", got)
	}
}

// Neither the cancel annotation nor Close (SIGTERM) commits a replace that
// waits for Commit.
func TestShutdownCommitsNoPendingReplace(t *testing.T) {
	for _, annotation := range []bool{true, false} {
		path := filepath.Join(t.TempDir(), "annotations")
		s, p := newWriteTestServer(t, &Config{Outputs: []iospec.Output{{Table: "raw.orders"}},
			PodAnnotationsPath: path, CancelPollInterval: 5 * time.Millisecond})
		commits := recordCommits(s)
		openClose(t, s, "orders")
		if annotation {
			if err := os.WriteFile(path, []byte("datuplet.io/cancel=\"true\"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(5 * time.Second); !p.interrupted(); time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("cancel annotation not observed")
				}
			}
		} else if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if resp, err := s.Commit(context.Background(), &pb.CommitRequest{}); err != nil || resp.Success {
			t.Errorf("annotation %v: Commit = %+v, %v; want failure", annotation, resp, err)
		}
		if got := commits(); len(got) != 0 {
			t.Errorf("annotation %v: commits = %q, want none", annotation, got)
		}
	}
}

// A table with a replace or replace_partitions writer takes no other writer,
// whichever output entry and name reach it, in either order.
func TestOneWriterPerReplacedPhysicalTable(t *testing.T) {
	appendMode := &iospec.Write{Mode: "append"}
	partitions := iospec.Output{Table: "raw.orders", Alias: "o", Write: &iospec.Write{Mode: "replace_partitions"},
		PartitionBy: []iospec.PartitionField{{Column: "id"}}}
	tests := []struct {
		name  string
		entry iospec.Output
		want  codes.Code
	}{
		{"replace", iospec.Output{Table: "raw.orders", Alias: "o"}, codes.FailedPrecondition},
		{"replace_partitions", partitions, codes.FailedPrecondition},
		{"append", iospec.Output{Table: "raw.orders", Alias: "o", Write: appendMode}, codes.OK},
	}
	for _, tc := range tests {
		for _, order := range [][]string{{"o", "orders"}, {"orders", "o"}} {
			t.Run(tc.name+"/"+strings.Join(order, " then "), func(t *testing.T) {
				s, _ := newWriteTestServer(t, &Config{Outputs: []iospec.Output{tc.entry, {Bucket: "raw", Write: appendMode}}})
				openClose(t, s, order[0])
				_, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: order[1], InputFormat: pb.DataFormat_FORMAT_CSV})
				if status.Code(err) != tc.want {
					t.Fatalf("second writer: %v, want %v", err, tc.want)
				}
			})
		}
	}
}

// blockedPool gives s a one-worker pool whose first commit blocks until
// release is called. started is closed when that commit runs; ran reports the
// tables committed once every job of the pool has ended.
func blockedPool(t *testing.T, s *ServerV2) (started chan struct{}, release func(), ran func() []string) {
	t.Helper()
	started, unblock := make(chan struct{}), make(chan struct{})
	var tables []string // one worker: written by one job at a time
	pool := NewCommitPool(CommitPoolConfig{
		Workers: 1, MaxQueueSize: 8, CatalogFn: okCatalogFn,
		CommitFn: func(_ context.Context, _ catalog.Catalog, ident icebergtable.Identifier,
			paths []string, _ *icebergjob.PartitionedFiles, _ icebergjob.WriteMode, _ string) (*icebergjob.CommitResult, error) {
			tables = append(tables, strings.Join(ident, "."))
			if len(tables) == 1 {
				close(started)
				<-unblock
			}
			return &icebergjob.CommitResult{DataFilesAdded: len(paths), SnapshotIDAfter: "1"}, nil
		},
	})
	s.setCommitPoolForTest(pool)
	return started, func() { close(unblock) }, func() []string {
		pool.wg.Wait()
		return slices.Clone(tables)
	}
}

func writeAndClose(t *testing.T, s *ServerV2, table string) {
	t.Helper()
	id := openIPCWriter(t, s, table)
	if !chunkWriters["grpc"](s, id, ipcPayload(t, rowCapBatch(t, 1))) {
		t.Fatal("chunk rejected")
	}
	if _, err := s.CloseWriter(context.Background(), &pb.CloseWriterRequest{WriterId: id}); err != nil {
		t.Fatal(err)
	}
}

// A Commit cancelled while an empty replace is queued fails, and the replace
// never runs.
func TestCancelledCommitDropsQueuedReplace(t *testing.T) {
	for _, before := range []bool{true, false} {
		name := map[bool]string{true: "cancelled before Commit", false: "cancelled while queued"}[before]
		t.Run(name, func(t *testing.T) {
			s, _ := newWriteTestServer(t, &Config{Outputs: []iospec.Output{
				{Table: "raw.orders"}, {Table: "raw.log", Write: &iospec.Write{Mode: "append"}},
			}})
			started, release, ran := blockedPool(t, s)
			writeAndClose(t, s, "log")
			<-started
			openClose(t, s, "orders")

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if before {
				cancel()
			} else {
				go func() {
					for {
						s.commitPool.mu.Lock()
						queued := s.commitPool.inflight == 2
						s.commitPool.mu.Unlock()
						if queued {
							cancel()
							return
						}
						time.Sleep(time.Millisecond)
					}
				}()
			}
			resp, err := s.Commit(ctx, &pb.CommitRequest{})
			if status.Code(err) != codes.Canceled {
				t.Errorf("Commit = %+v, %v; want Canceled", resp, err)
			}
			release()
			if got := ran(); !slices.Equal(got, []string{"raw.log"}) {
				t.Errorf("committed %q, want only raw.log", got)
			}
			if resp, err := s.Commit(context.Background(), &pb.CommitRequest{}); err != nil || resp.Success {
				t.Errorf("repeated Commit = %+v, %v; want the same failure", resp, err)
			}
		})
	}
}

// The pool's Cancel (cancel annotation, SIGTERM) drops queued jobs, also when
// a worker becomes free at the same moment.
func TestPoolCancelDropsQueuedJobs(t *testing.T) {
	for range 50 {
		s, _ := newWriteTestServer(t, &Config{})
		started, release, ran := blockedPool(t, s)
		for _, table := range []string{"a", "b", "c"} {
			if err := s.commitPool.Dispatch(context.Background(), CommitJob{WriterID: table, Namespace: "raw", Table: table,
				Mode: icebergjob.WriteModeFullLoad}); err != nil {
				t.Fatal(err)
			}
		}
		<-started
		// Cancel both the queue and the block, so queued jobs see a free
		// worker and the cancel together.
		s.commitPool.Cancel()
		release()
		if got := ran(); len(got) != 1 {
			t.Fatalf("committed %q after Cancel, want only the job in flight", got)
		}
	}
}
