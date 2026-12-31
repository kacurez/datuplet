package datagateway

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func tableStatuses(resp *pb.CommitResponse) map[string]pb.TableCommitResult_Status {
	out := map[string]pb.TableCommitResult_Status{}
	for _, b := range resp.GetBuckets() {
		for _, tbl := range b.Tables {
			out[b.Bucket+"."+tbl.Table] = tbl.Status
		}
	}
	return out
}

// chunkWriters are the two write endpoints; each reports the refusal of a
// chunk as its code.
var chunkWriters = map[string]func(s *ServerV2, writerID string, data []byte) codes.Code{
	"grpc": func(s *ServerV2, writerID string, data []byte) codes.Code {
		_, err := s.WriteChunk(context.Background(), &pb.WriteChunkRequest{WriterId: writerID, Data: data})
		return status.Code(err)
	},
	"http": func(s *ServerV2, writerID string, data []byte) codes.Code {
		w := httpWrite(s, writerID, data)
		switch {
		case w.Code == http.StatusOK:
			return codes.OK
		case strings.Contains(w.Body.String(), "FAILED_PRECONDITION"):
			return codes.FailedPrecondition
		}
		return codes.Unknown
	},
}

var appendMode = &iospec.Write{Mode: "append"}

// barrierOutputs are tables of every write mode in bucket raw.
func barrierOutputs() []iospec.Output {
	return []iospec.Output{
		{Table: "raw.replace"}, {Table: "raw.other"}, {Table: "raw.append", Write: appendMode},
		{Table: "raw.replace_partitions", Write: &iospec.Write{Mode: "replace_partitions"},
			PartitionBy: []iospec.PartitionField{{Column: "id"}}},
	}
}

var writeModes = []string{"replace", "append", "replace_partitions"}

func barrierServer(t *testing.T) (*ServerV2, *fakeDataPlane, func() []string) {
	t.Helper()
	s, p := newWriteTestServer(t, &Config{Outputs: barrierOutputs()})
	return s, p, recordCommits(s)
}

func closeWriter(s *ServerV2, id string) (*pb.CloseWriterResponse, error) {
	return s.CloseWriter(context.Background(), &pb.CloseWriterRequest{WriterId: id})
}

func commit(s *ServerV2) (*pb.CommitResponse, error) {
	return s.Commit(context.Background(), &pb.CommitRequest{})
}

func writeRows(t *testing.T, s *ServerV2, table string, rows int) (writerID string) {
	t.Helper()
	id := openIPCWriter(t, s, table)
	if c := chunkWriters["grpc"](s, id, ipcPayload(t, rowCapBatch(t, rows))); c != codes.OK {
		t.Fatalf("chunk rejected: %v", c)
	}
	return id
}

func writeAndClose(t *testing.T, s *ServerV2, table string) {
	t.Helper()
	if _, err := closeWriter(s, writeRows(t, s, table, 1)); err != nil {
		t.Fatal(err)
	}
}

// commitRefused checks that Commit fails with FailedPrecondition naming table,
// that a repeated one does too, and that nothing was committed.
func commitRefused(t *testing.T, s *ServerV2, commits func() []string, table string) {
	t.Helper()
	for range 2 {
		resp, err := commit(s)
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), table) {
			t.Errorf("Commit = %+v, %v; want FailedPrecondition naming %s", resp, err, table)
		}
	}
	if got := commits(); len(got) != 0 {
		t.Errorf("commits = %q, want none", got)
	}
}

// Closing writers commits nothing. A component that fails for another reason
// closes its writers during cleanup and exits without Commit.
func TestCloseWithoutCommitCommitsNothing(t *testing.T) {
	s, _, commits := barrierServer(t)
	for _, mode := range writeModes {
		writeAndClose(t, s, mode)
	}
	openClose(t, s, "other")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if got := commits(); len(got) != 0 {
		t.Errorf("commits = %q, want none", got)
	}
}

// A writer with a rejected chunk, or one never closed, fails the Commit, and
// no table is committed.
func TestCommitRefusesFailedOrOpenWriter(t *testing.T) {
	const good, empty, bad = "good", "empty", "bad"
	tests := []struct {
		name   string
		chunks []string
		close  bool
	}{
		{"malformed first chunk, not closed", []string{bad}, false},
		{"malformed first chunk, then closed", []string{bad}, true},
		{"never written, never closed", nil, false},
		{"rows, never closed", []string{good}, false},
		{"zero-row chunk, never closed", []string{empty}, false},
		{"failed chunk after good ones, not closed", []string{good, bad}, false},
		{"failed chunk after good ones, then closed", []string{good, bad}, true},
		{"good chunk after a failed one, then closed", []string{bad, good}, true},
	}
	for _, mode := range writeModes {
		for endpoint, write := range chunkWriters {
			for _, tc := range tests {
				t.Run(mode+"/"+endpoint+"/"+tc.name, func(t *testing.T) {
					s, _, commits := barrierServer(t)
					openClose(t, s, "other") // a replace that would empty its table
					id := openIPCWriter(t, s, mode)
					for _, c := range tc.chunks {
						data := []byte("not an ipc stream")
						switch c {
						case good:
							data = ipcPayload(t, rowCapBatch(t, 2))
						case empty:
							data = ipcPayload(t, rowCapBatch(t, 0))
						}
						if code := write(s, id, data); (code == codes.OK) != (c != bad) {
							t.Fatalf("%s chunk: %v", c, code)
						}
					}
					if tc.close {
						if _, err := closeWriter(s, id); err == nil {
							t.Error("CloseWriter after a failed chunk succeeded")
						}
					}
					commitRefused(t, s, commits, "raw."+mode)
				})
			}
		}
	}
}

// A chunk that arrives while its writer is being closed, or later, is refused
// and fails the Commit.
func TestChunkDuringOrAfterCloseFailsCommit(t *testing.T) {
	for endpoint, write := range chunkWriters {
		for _, during := range []bool{true, false} {
			name := map[bool]string{true: "during", false: "after"}[during]
			t.Run(endpoint+"/"+name, func(t *testing.T) {
				s, p, commits := barrierServer(t)
				chunk := ipcPayload(t, rowCapBatch(t, 2))
				id := writeRows(t, s, "replace", 2)
				if during {
					p.writers[0].beforeCloseLock = func() {
						if c := write(s, id, chunk); c != codes.FailedPrecondition {
							t.Errorf("chunk during the close: %v", c)
						}
					}
				}
				if _, err := closeWriter(s, id); (err != nil) != during {
					t.Errorf("CloseWriter: %v", err)
				}
				if !during {
					if c := write(s, id, chunk); c != codes.FailedPrecondition {
						t.Errorf("chunk after the close: %v", c)
					}
				}
				commitRefused(t, s, commits, "raw.replace")
			})
		}
	}
}

// While a chunk is processed its writer cannot be closed, and a Commit fails.
func TestCloseAndCommitDuringChunk(t *testing.T) {
	for _, commitToo := range []bool{false, true} {
		for endpoint, write := range chunkWriters {
			s, p, commits := barrierServer(t)
			id := writeRows(t, s, "replace", 1)
			p.writers[0].beforeWriteLock = func() {
				if _, err := closeWriter(s, id); status.Code(err) != codes.FailedPrecondition {
					t.Errorf("%s: CloseWriter during a chunk: %v", endpoint, err)
				}
				if commitToo {
					commitRefused(t, s, commits, "raw.replace")
				}
			}
			// The failed Commit aborts the writer under the chunk.
			if c := write(s, id, ipcPayload(t, rowCapBatch(t, 1))); (c == codes.OK) == commitToo {
				t.Fatalf("%s: chunk: %v", endpoint, c)
			}
			if commitToo {
				commitRefused(t, s, commits, "raw.replace")
				continue
			}
			if _, err := closeWriter(s, id); err != nil {
				t.Fatal(err)
			}
			if resp, err := commit(s); err != nil || !resp.Success || len(commits()) != 1 {
				t.Errorf("%s: Commit = %+v, %v, commits %q", endpoint, resp, err, commits())
			}
		}
	}
}

// A Commit that arrives while a writer is being closed fails, and so does the
// close.
func TestCommitDuringClose(t *testing.T) {
	s, p, commits := barrierServer(t)
	id := writeRows(t, s, "append", 1)
	p.writers[0].beforeCloseLock = func() { commitRefused(t, s, commits, "raw.append") }
	if _, err := closeWriter(s, id); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CloseWriter = %v, want FailedPrecondition", err)
	}
	commitRefused(t, s, commits, "raw.append")
}

// Concurrent and repeated closes of a writer report the same files, which are
// committed once.
func TestConcurrentCloseWriter(t *testing.T) {
	s, p, commits := barrierServer(t)
	id := writeRows(t, s, "replace", 3)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	p.writers[0].beforeCloseLock = func() {
		once.Do(func() { close(entered) })
		<-release
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp, err := closeWriter(s, id); err != nil || resp.TotalRows != 3 || resp.FilesWritten != 1 {
				t.Errorf("CloseWriter = %+v, %v", resp, err)
			}
		}()
	}
	<-entered
	close(release)
	wg.Wait()
	resp, err := commit(s)
	if err != nil || !resp.Success || len(commits()) != 1 {
		t.Errorf("Commit = %+v, %v, commits %q", resp, err, commits())
	}
}

// Once Commit is running, has succeeded or has failed, no write call is
// admitted.
func TestSessionTakesNoCallsAfterCommit(t *testing.T) {
	refusedCalls := func(t *testing.T, s *ServerV2, writerID string) {
		t.Helper()
		if _, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: "other"}); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("OpenWriter: %v", err)
		}
		for endpoint, write := range chunkWriters {
			if c := write(s, writerID, ipcPayload(t, rowCapBatch(t, 1))); c != codes.FailedPrecondition {
				t.Errorf("%s chunk: %v", endpoint, c)
			}
		}
		if _, err := closeWriter(s, writerID); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("CloseWriter: %v", err)
		}
	}
	t.Run("committing, then committed", func(t *testing.T) {
		s, _, _ := barrierServer(t)
		id, commits := "", 0
		s.setCommitPoolForTest(testPool(t, 1, func(context.Context, string) error {
			commits++
			refusedCalls(t, s, id)
			if _, err := commit(s); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("concurrent Commit: %v", err)
			}
			return nil
		}))
		id = writeRows(t, s, "replace", 1)
		if _, err := closeWriter(s, id); err != nil {
			t.Fatal(err)
		}
		first, err := commit(s)
		if err != nil || !first.Success {
			t.Fatalf("Commit = %+v, %v", first, err)
		}
		if id := first.Buckets[0].Tables[0].SnapshotId; id != 1 {
			t.Errorf("snapshot_id = %d, want 1", id)
		}
		refusedCalls(t, s, id)
		if again, err := commit(s); err != nil || again != first || commits != 1 {
			t.Errorf("repeated Commit = %+v, %v after %d commits; want the first response", again, err, commits)
		}
	})
	t.Run("failed", func(t *testing.T) {
		s, p, commits := barrierServer(t)
		id := writeRows(t, s, "replace", 1)
		commitRefused(t, s, commits, "raw.replace")
		refusedCalls(t, s, id)
		commitRefused(t, s, commits, "raw.replace")
		if p.opens != 1 {
			t.Errorf("%d plane writers opened, want 1", p.opens)
		}
	})
}

// All writers of a table, whichever output entry they came through, make one
// commit with all their files.
func TestWritersOfATableShareOneCommit(t *testing.T) {
	for _, mode := range writeModes {
		t.Run(mode, func(t *testing.T) {
			s, _ := newWriteTestServer(t, &Config{Outputs: append(barrierOutputs(), iospec.Output{Bucket: "raw", Write: &iospec.Write{Mode: "append"}})})
			commits := recordCommits(s)
			writeAndClose(t, s, mode)
			openClose(t, s, mode) // without rows: must not empty the table
			writeAndClose(t, s, mode)
			resp, err := commit(s)
			if err != nil || !resp.Success || resp.Buckets[0].Tables[0].RowsAdded != 2 {
				t.Fatalf("Commit = %+v, %v", resp, err)
			}
			got := commits()
			if len(got) != 1 || !strings.Contains(got[0], "-w1-") || !strings.Contains(got[0], "-w3-") {
				t.Errorf("commits = %q, want one with the files of w1 and w3", got)
			}
		})
	}
}

// Two outputs entries can reach one table with different write modes; its
// writers must agree on one.
func TestWritersOfATableShareTheMode(t *testing.T) {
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

// commitJob is the commit made from the table's intent.
func (t *outputTable) commitJob() (CommitJob, bool, error) {
	in, ok, err := t.intent()
	if err != nil || !ok {
		return CommitJob{}, ok, err
	}
	job, err := commitJob(&in)
	return job, true, err
}

// The merged commit keeps every file's partition tuple, and refuses files of
// two partition specs.
func TestCommitJobMergesPartitions(t *testing.T) {
	file := func(path string, spec int, tuple map[int]any) *writerState {
		return &writerState{files: []WrittenFile{{Path: path, SpecID: spec, Partition: tuple}}}
	}
	a, b := map[int]any{1000: int32(1)}, map[int]any{1000: nil}
	table := func(ws ...*writerState) *outputTable {
		return &outputTable{bucket: "raw", table: "t", mode: icebergjob.WriteModeFullLoad, writers: ws}
	}
	job, ok, err := table(file("a", 2, a), file("b", 2, b)).commitJob()
	if err != nil || !ok || !slices.Equal(job.DataPaths, []string{"a", "b"}) || job.Partition.SpecID != 2 ||
		len(job.Partition.Tuples) != 2 || job.Partition.Tuples[0][1000] != int32(1) || job.Partition.Tuples[1][1000] != nil {
		t.Errorf("job = %+v %+v, %v, %v", job, job.Partition, ok, err)
	}
	for _, second := range []*writerState{file("b", 3, b), file("b", 2, nil)} {
		if _, _, err := table(file("a", 2, a), second).commitJob(); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("mixed specs: %v, want FailedPrecondition", err)
		}
	}

	// Sort order ids are part of the job when a file has one.
	sorted := &writerState{files: []WrittenFile{{Path: "a", SortOrderID: 3}, {Path: "b"}}}
	if job, ok, err := table(sorted).commitJob(); err != nil || !ok || job.Partition == nil || !slices.Equal(job.Partition.SortOrderIDs, []int{3, 0}) || len(job.Partition.Tuples) != 2 {
		t.Errorf("sorted job = %+v, %v, %v", job, ok, err)
	}
	// Files without tuples carry their spec id alone.
	if job, ok, err := table(file("a", 2, nil), file("b", 2, nil)).commitJob(); err != nil || !ok || job.Partition == nil || job.Partition.SpecID != 2 ||
		job.Partition.Tuples != nil || job.Partition.SortOrderIDs != nil || job.Partition.Layout != nil {
		t.Errorf("job of unpartitioned files = %+v, %v, %v", job.Partition, ok, err)
	}

	// A change of the layout is part of the job, also without rows.
	layout := func(id, field int, declared bool) *icebergjob.Layout {
		return &icebergjob.Layout{SortOrder: icebergtable.UnsortedSortOrder, PartitionSpec: iceberg.NewPartitionSpecID(id, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: field, Name: "k", Transform: iceberg.IdentityTransform{}}), DeclaresSpec: declared}
	}
	empty := func(l *icebergjob.Layout) *writerState { return &writerState{basePath: "x", layout: l} }
	full := func(l *icebergjob.Layout, spec int) *writerState {
		return &writerState{basePath: "x", layout: l, files: []WrittenFile{{Path: "a", SpecID: spec, Partition: a}}}
	}
	job, ok, err = table(empty(layout(2, 1000, true))).commitJob()
	if err != nil || !ok || job.Partition == nil || !job.Partition.Layout.DeclaresSpec || job.Partition.SpecID != 2 {
		t.Errorf("empty job with a layout = %+v, %v, %v", job, ok, err)
	}
	if job, ok, err = table(empty(layout(2, 1000, false))).commitJob(); err != nil || !ok || job.Partition != nil {
		t.Errorf("empty job without a declared layout = %+v, %v, %v", job, ok, err)
	}
	// It is what any of the writers declares.
	for _, ws := range [][]*writerState{{full(layout(2, 1000, true), 2), empty(layout(2, 1000, false))}, {empty(layout(2, 1000, false)), full(layout(2, 1000, true), 2)}} {
		if job, ok, err = table(ws...).commitJob(); err != nil || !ok || !job.Partition.Layout.DeclaresSpec || len(job.Partition.Tuples) != 1 {
			t.Errorf("job of a declared and an undeclared layout = %+v, %v, %v", job, ok, err)
		}
	}
	// A writer without files counts too: the tuples of the others must not be
	// taken for its layout's.
	for name, ws := range map[string][]*writerState{
		"no layout":                  {empty(layout(2, 1000, true)), empty(nil)},
		"other field id, then empty": {full(layout(2, 1000, true), 2), empty(layout(2, 1001, true))},
		"empty, then other field id": {empty(layout(2, 1001, true)), full(layout(2, 1000, true), 2)},
		"other spec id":              {full(layout(2, 1000, false), 2), empty(layout(3, 1000, false))},
		"file of another spec":       {full(layout(2, 1000, true), 3)},
	} {
		if _, _, err := table(ws...).commitJob(); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("%s: %v, want FailedPrecondition", name, err)
		}
	}
}

// Without rows only a replace commits, with a chunk of zero rows or none.
func TestZeroRowsPerMode(t *testing.T) {
	s, _, commits := barrierServer(t)
	for _, mode := range writeModes {
		openClose(t, s, mode)
	}
	if _, err := closeWriter(s, writeRows(t, s, "append", 0)); err != nil {
		t.Fatal(err)
	}
	resp, err := commit(s)
	if err != nil || !resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	st := tableStatuses(resp)
	if st["raw.replace"] != pb.TableCommitResult_STATUS_COMMITTED || st["raw.append"] != pb.TableCommitResult_STATUS_SKIPPED ||
		st["raw.replace_partitions"] != pb.TableCommitResult_STATUS_SKIPPED {
		t.Errorf("statuses = %v", st)
	}
	if got, want := commits(), []string{"raw.replace FULL_LOAD "}; !slices.Equal(got, want) {
		t.Errorf("commits = %q, want %q", got, want)
	}
}

// When one table's commit fails, the response tells which were committed.
func TestCommitReportsPartialFailure(t *testing.T) {
	s, _, _ := barrierServer(t)
	s.setCommitPoolForTest(testPool(t, 4, func(_ context.Context, table string) error {
		if table == "append" {
			return errors.New("synthetic")
		}
		return nil
	}))
	writeAndClose(t, s, "replace")
	writeAndClose(t, s, "append")
	resp, err := commit(s)
	if err != nil || resp.Success || !strings.HasPrefix(resp.Error, "commit failed for raw.append; already committed: raw.replace; the next attempt or run of this component carries out commit ") ||
		resp.Buckets[0].Status != pb.BucketCommitResult_STATUS_FAILED {
		t.Errorf("Commit = %+v, %v", resp, err)
	}
	if st := tableStatuses(resp); st["raw.replace"] != pb.TableCommitResult_STATUS_COMMITTED || st["raw.append"] != pb.TableCommitResult_STATUS_FAILED {
		t.Errorf("statuses = %v", st)
	}
	if _, err := commit(s); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("repeated Commit: %v, want FailedPrecondition", err)
	}
}

// A Commit cancelled before or while its jobs wait for a worker starts none of
// them and never succeeds.
func TestCancelledCommit(t *testing.T) {
	for _, before := range []bool{true, false} {
		name := map[bool]string{true: "before Commit", false: "while queued"}[before]
		t.Run(name, func(t *testing.T) {
			s, _, _ := barrierServer(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var ran []string // one worker
			s.setCommitPoolForTest(testPool(t, 1, func(_ context.Context, table string) error {
				ran = append(ran, table)
				cancel()
				return nil
			}))
			writeAndClose(t, s, "append")
			openClose(t, s, "replace")
			openClose(t, s, "other")
			want := []string{"append"}
			if before {
				cancel()
				want = nil
			}
			if resp, err := s.Commit(ctx, &pb.CommitRequest{}); status.Code(err) != codes.Canceled {
				t.Errorf("Commit = %+v, %v; want Canceled", resp, err)
			}
			if !slices.Equal(ran, want) {
				t.Errorf("committed %q, want %q", ran, want)
			}
			if _, err := commit(s); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("repeated Commit: %v, want FailedPrecondition", err)
			}
		})
	}
}

// A Commit cancelled as its last result arrives, or before it with no writer
// at all, does not succeed either.
func TestCancelledCommitNeverSucceeds(t *testing.T) {
	for _, writers := range []bool{true, false} {
		s, _, _ := barrierServer(t)
		ctx, cancel := context.WithCancel(context.Background())
		s.setCommitPoolForTest(testPool(t, 1, func(context.Context, string) error { cancel(); return nil }))
		if writers {
			writeAndClose(t, s, "append")
		} else {
			cancel()
		}
		if resp, err := s.Commit(ctx, &pb.CommitRequest{}); status.Code(err) != codes.Canceled {
			t.Errorf("writers %v: Commit = %+v, %v; want Canceled", writers, resp, err)
		}
	}
}

// A run cancelled while the last commit is in flight fails the Commit, which
// tells what landed.
func TestRunCancelledDuringLastCommit(t *testing.T) {
	for _, watcher := range []bool{true, false} {
		s, _, _ := barrierServer(t)
		s.setCommitPoolForTest(testPool(t, 1, func(context.Context, string) error {
			if watcher {
				s.mu.Lock()
				s.cancelled = true
				s.mu.Unlock()
			} else {
				s.commitPool.Cancel()
			}
			return nil
		}))
		writeAndClose(t, s, "append")
		resp, err := commit(s)
		if err != nil || resp.Success || resp.Error != "run cancelled; tables committed: raw.append" ||
			tableStatuses(resp)["raw.append"] != pb.TableCommitResult_STATUS_COMMITTED {
			t.Errorf("watcher %v: Commit = %+v, %v", watcher, resp, err)
		}
		if _, err := commit(s); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("watcher %v: repeated Commit: %v, want FailedPrecondition", watcher, err)
		}
	}
}

// A Commit that fails before it commits anything aborts the plane writers that
// were not closed, and only those.
func TestFailedCommitAbortsUnfinishedWriters(t *testing.T) {
	for _, tc := range []string{"poisoned", "open", "cancelled"} {
		t.Run(tc, func(t *testing.T) {
			s, p, commits := barrierServer(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			writeAndClose(t, s, "other")
			id := writeRows(t, s, "append", 1)
			writeRows(t, s, "replace", 1)
			switch tc {
			case "poisoned":
				if c := chunkWriters["http"](s, id, []byte("not an ipc stream")); c == codes.OK {
					t.Fatal("malformed chunk accepted")
				}
				if _, err := closeWriter(s, id); err == nil {
					t.Fatal("CloseWriter after a failed chunk succeeded")
				}
			case "cancelled":
				cancel()
			}
			if resp, err := s.Commit(ctx, &pb.CommitRequest{}); err == nil {
				t.Fatalf("Commit = %+v, want an error", resp)
			}
			for i, w := range p.writers {
				w.mu.Lock()
				if w.aborted != (i > 0) {
					t.Errorf("plane writer %d: aborted = %v", i, w.aborted)
				}
				w.mu.Unlock()
			}
			if got := commits(); len(got) != 0 {
				t.Errorf("commits = %q, want none", got)
			}
		})
	}
}

// A first chunk that is still creating its table when the Commit fails leaves
// no live plane writer.
func TestFailedCommitDuringFirstChunk(t *testing.T) {
	s, p, commits := barrierServer(t)
	fr := &fakeResolver{entered: make(chan struct{}), release: make(chan struct{})}
	s.lakekeeperResolver = fr
	id := openIPCWriter(t, s, "append")
	written := make(chan codes.Code, 1)
	payload := ipcPayload(t, rowCapBatch(t, 1))
	go func() { written <- chunkWriters["grpc"](s, id, payload) }()
	<-fr.entered
	commitRefused(t, s, commits, "raw.append")
	close(fr.release)
	if c := <-written; c != codes.FailedPrecondition {
		t.Errorf("chunk = %v, want FailedPrecondition", c)
	}
	for i, w := range p.writers {
		w.mu.Lock()
		if !w.aborted {
			t.Errorf("plane writer %d is live", i)
		}
		w.mu.Unlock()
	}
}

// A commit whose catalog request stalls ends the Commit as failed, with the
// table's outcome unknown.
func TestStalledCatalogRequestFailsCommit(t *testing.T) {
	s, _, _ := barrierServer(t)
	pool := testPool(t, 1, func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() })
	pool.cfg.Timeout = 10 * time.Millisecond
	s.setCommitPoolForTest(pool)
	writeAndClose(t, s, "append")
	resp, err := commit(s)
	if err != nil || resp.Success || !strings.HasPrefix(resp.Error, "commit failed for raw.append (outcome unknown); no other table was committed; the next attempt or run ") {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	if msg := resp.Buckets[0].Tables[0].Error; !strings.Contains(msg, "outcome of the commit is unknown") || !strings.Contains(msg, "10ms") {
		t.Errorf("table error = %q", msg)
	}
}

// Parallel first chunks without a schema: one infers it, and the others are
// parsed with it, so a chunk with other fields does not land in the wrong
// column.
func TestParallelFirstChunksShareTheInferredSchema(t *testing.T) {
	for range 20 {
		s, p := newWriteTestServer(t, &Config{})
		open, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: "t", InputFormat: pb.DataFormat_FORMAT_JSONL})
		if err != nil {
			t.Fatal(err)
		}
		var inferred atomic.Int32
		var wg sync.WaitGroup
		for i := range 8 {
			row := []byte([]string{`{"a":1}`, `{"b":2}`}[i%2] + "\n")
			wg.Go(func() {
				if i%4 < 2 {
					if w := httpWrite(s, open.WriterId, row); w.Code != http.StatusOK {
						t.Errorf("http chunk %s: %s", row, w.Body)
					} else if strings.Contains(w.Body.String(), "inferred_schema") {
						inferred.Add(1)
					}
					return
				}
				resp, err := s.WriteChunk(context.Background(), &pb.WriteChunkRequest{WriterId: open.WriterId, Data: row})
				if err != nil {
					t.Errorf("grpc chunk %s: %v", row, err)
				} else if resp.InferredSchema != nil {
					inferred.Add(1)
				}
			})
		}
		wg.Wait()
		if n := inferred.Load(); n != 1 || len(p.writers) != 1 {
			t.Fatalf("%d schemas adopted, %d plane writers; want 1 and 1", n, len(p.writers))
		}
		column := p.writers[0].spec.Schema.Field(0).Name
		values := 0
		for _, rec := range p.writers[0].recorded() {
			if got := rec.Schema().Field(0).Name; got != column {
				t.Errorf("a chunk with column %q was written to column %q", got, column)
			}
			values += int(rec.NumRows()) - rec.Column(0).NullN()
		}
		if values != 4 {
			t.Errorf("%d values in column %q, want 4", values, column)
		}
	}
}

// Neither the cancel annotation nor Close (SIGTERM) commits, and a Commit
// afterwards fails.
func TestShutdownCommitsNothing(t *testing.T) {
	for _, annotation := range []bool{true, false} {
		path := filepath.Join(t.TempDir(), "annotations")
		s, p := newWriteTestServer(t, &Config{Outputs: barrierOutputs(),
			PodAnnotationsPath: path, CancelPollInterval: 5 * time.Millisecond})
		commits := recordCommits(s)
		openClose(t, s, "replace")
		writeAndClose(t, s, "append")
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
		if resp, err := commit(s); err == nil && resp.Success {
			t.Errorf("annotation %v: Commit = %+v; want failure", annotation, resp)
		}
		if got := commits(); len(got) != 0 {
			t.Errorf("annotation %v: commits = %q, want none", annotation, got)
		}
	}
}

// recordCommits makes s's pool record "<table> <mode> <paths>" per commit
// instead of committing.
func recordCommits(s *ServerV2) func() []string {
	var mu sync.Mutex
	var got []string
	s.setCommitPoolForTest(NewCommitPool(CommitPoolConfig{
		Workers: 1, CatalogFn: okCatalogFn,
		CommitFn: func(_ context.Context, _ catalog.Catalog, job CommitJob) (*icebergjob.CommitResult, error) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, job.Namespace+"."+job.Table+" "+string(job.Mode)+" "+strings.Join(job.DataPaths, ","))
			return &icebergjob.CommitResult{DataFilesAdded: len(job.DataPaths), SnapshotIDAfter: "1"}, nil
		},
	}))
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(got)
	}
}
