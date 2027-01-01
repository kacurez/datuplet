package datagateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// clientFor is a protocolClient without long waits.
func clientFor(url string) *protocolClient {
	c := newProtocolClient(url+jwksPath, "tok", "run", "a/b")
	c.retryFor, c.heldFor, c.minBackoff = 300*time.Millisecond, 2*time.Second, time.Millisecond
	return c
}

func TestProtocolClientRetries(t *testing.T) {
	held := `{"kind":"component_held","error":"run x holds it"}`
	tests := map[string]struct {
		answers []string // "<status> <body>", the last one repeats
		calls   int      // 0: more than one
		kind    string   // of the refusal
		noReply bool
	}{
		"ok":                    {answers: []string{`200 {"ok":true}`}, calls: 1},
		"5xx, then ok":          {answers: []string{`503 `, `500 {"kind":"internal","error":"db"}`, `200 {"ok":true}`}, calls: 3},
		"cut answer, then ok":   {answers: []string{`200 {"ok":`, `200 {"ok":true}`}, calls: 2},
		"held, then ok":         {answers: []string{`409 ` + held, `409 ` + held, `200 {"ok":true}`}, calls: 3},
		"held for too long":     {answers: []string{`409 ` + held}, kind: commitproto.KindComponentHeld},
		"definitive refusal":    {answers: []string{`409 {"kind":"stale_epoch","error":"replaced"}`}, calls: 1, kind: commitproto.KindStaleEpoch},
		"unauthorized":          {answers: []string{`401 {"kind":"unauthorized","error":"no"}`}, calls: 1, kind: commitproto.KindUnauthorized},
		"redirect not followed": {answers: []string{`302 `}, calls: 1},
		"down":                  {answers: []string{`502 bad gateway`}, noReply: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(calls.Add(1))
				if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer tok" ||
					r.URL.EscapedPath() != "/internal/v1/runs/run/components/a%2Fb/complete" {
					t.Errorf("request %s %s", r.Method, r.URL.EscapedPath())
				}
				var code int
				answer := tc.answers[min(n, len(tc.answers))-1]
				fmt.Sscanf(answer, "%d", &code)
				if code == http.StatusFound {
					w.Header().Set("Location", "/elsewhere")
				}
				w.WriteHeader(code)
				w.Write([]byte(answer[4:])) //nolint:errcheck
			}))
			defer srv.Close()
			err := clientFor(srv.URL).Complete(context.Background(), commitproto.CompleteRequest{})
			if n := int(calls.Load()); tc.calls != 0 && n != tc.calls || tc.calls == 0 && n < 2 {
				t.Errorf("%d calls, want %d", n, tc.calls)
			}
			ok := strings.HasSuffix(tc.answers[len(tc.answers)-1], `{"ok":true}`)
			if (err == nil) != ok || commitproto.KindOf(err) != tc.kind || errors.Is(err, errNoAnswer) != tc.noReply {
				t.Errorf("err = %v", err)
			}
			if err != nil && strings.Contains(err.Error(), "tok") {
				t.Errorf("the error has the token: %v", err)
			}
		})
	}
}

// Retry-After is waited for, and a cancelled context ends the wait.
func TestProtocolClientRetryAfter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusConflict)
		w.Write([]byte(`{"kind":"component_held","error":"held"}`)) //nolint:errcheck
	}))
	defer srv.Close()
	c := clientFor(srv.URL)
	c.heldFor = time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Begin(ctx); !errors.Is(err, context.DeadlineExceeded) || commitproto.KindOf(err) != commitproto.KindComponentHeld {
		t.Errorf("err = %v", err)
	}
}

func TestProtocolClientRefusesLargeIntent(t *testing.T) {
	c := clientFor("http://pipeline-api.invalid")
	_, err := c.Prepare(context.Background(), commitproto.PrepareRequest{Intent: &commitproto.Intent{
		State: []byte(`"` + strings.Repeat("x", commitproto.MaxPrepareBytes) + `"`)}})
	if commitproto.KindOf(err) != commitproto.KindInvalidRequest {
		t.Errorf("err = %v", err)
	}
}

// testProtocol counts the calls that reach a session of a memproto.Store, and
// fails those that have an error.
type testProtocol struct {
	commitProtocol
	prepareErr, completeErr error
	afterPrepare            func()
	prepares, completes     int
	blocks                  []string
}

func (p *testProtocol) Prepare(ctx context.Context, req commitproto.PrepareRequest) (*commitproto.PrepareResponse, error) {
	p.prepares++
	if p.prepareErr != nil {
		return nil, p.prepareErr
	}
	resp, err := p.commitProtocol.Prepare(ctx, req)
	if p.afterPrepare != nil {
		p.afterPrepare()
	}
	return resp, err
}

func (p *testProtocol) Complete(ctx context.Context, req commitproto.CompleteRequest) error {
	p.completes++
	if p.completeErr != nil {
		return p.completeErr
	}
	return p.commitProtocol.Complete(ctx, req)
}

func (p *testProtocol) Block(ctx context.Context, req commitproto.BlockRequest) error {
	p.blocks = append(p.blocks, req.Reason)
	return p.commitProtocol.Block(ctx, req)
}

// protocolServer is a barrierServer that has begun on store.
func protocolServer(t *testing.T, store *memproto.Store) (*ServerV2, *testProtocol) {
	t.Helper()
	s, _, _ := barrierServer(t)
	p := &testProtocol{commitProtocol: store.Session(s.config.GetRunID(), "loader", false)}
	s.config.ComponentName, s.config.PipelineName, s.protocol = "loader", "daily", p
	if err := s.begin(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s, p
}

func notApplicable() error {
	_, err := icebergjob.PinTable(goneCatalog{}, uuid.New()).LoadTable(context.Background(), icebergtable.Identifier{"raw", "append"})
	return err
}

// goneCatalog has the namespace of a table, but not the table.
type goneCatalog struct{ catalog.Catalog }

func (goneCatalog) LoadTable(context.Context, icebergtable.Identifier) (*icebergtable.Table, error) {
	return nil, catalog.ErrNoSuchTable
}
func (goneCatalog) CheckNamespaceExists(context.Context, icebergtable.Identifier) (bool, error) {
	return true, nil
}

// unreadableFile is the error of a commit of a data file for which S3 answers
// 404, and listing when it is asked which files there are.
func unreadableFile(t *testing.T, listing string) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		if r.URL.Query().Has("list-type") {
			fmt.Fprint(w, listing)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, "<Error><Code>NoSuchKey</Code></Error>")
	}))
	defer srv.Close()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	md, err := icebergtable.NewMetadata(schema, iceberg.UnpartitionedSpec, icebergtable.UnsortedSortOrder, "s3://b/t", nil)
	if err != nil {
		t.Fatal(err)
	}
	ident := icebergtable.Identifier{"raw", "append"}
	tbl := icebergtable.New(ident, md, "s3://b/t/m.json", iceio.LoadFSFunc(map[string]string{
		iceio.S3EndpointURL: srv.URL, iceio.S3Region: "local-01", iceio.S3AccessKeyID: "id", iceio.S3SecretAccessKey: "secret",
	}, "s3://b/t"), nil)
	_, err = icebergjob.CommitTableFiles(context.Background(), oneTable{tbl: tbl}, ident, []string{"s3://b/t/a.parquet"}, nil,
		icebergjob.WriteModeAppend, nil, "k")
	if err == nil || !strings.Contains(err.Error(), "a.parquet") {
		t.Fatalf("commit = %v, want an error about the file", err)
	}
	return err
}

// oneTable is a catalog with one table.
type oneTable struct {
	catalog.Catalog
	tbl *icebergtable.Table
}

func (c oneTable) LoadTable(context.Context, icebergtable.Identifier) (*icebergtable.Table, error) {
	return c.tbl, nil
}

// A commit is prepared, made with the keys of the intent, and completed.
func TestCommitProtocolHappyPath(t *testing.T) {
	store := memproto.New()
	s, p := protocolServer(t, store)
	var jobs []CommitJob
	s.setCommitPoolForTest(NewCommitPool(CommitPoolConfig{Workers: 1, CatalogFn: okCatalogFn,
		CommitFn: func(_ context.Context, _ catalog.Catalog, job CommitJob) (*icebergjob.CommitResult, error) {
			if in, _ := store.Unresolved("loader"); in == nil {
				t.Error("a table is committed before the prepare")
			}
			jobs = append(jobs, job)
			return &icebergjob.CommitResult{DataFilesAdded: len(job.DataPaths), SnapshotIDAfter: "77"}, nil
		}}))
	openClose(t, s, "replace") // empties the table
	writeAndClose(t, s, "append")
	resp, err := commit(s)
	if err != nil || !resp.Success || resp.Buckets[0].Tables[0].SnapshotId != 77 {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	if again, err := commit(s); err != nil || again != resp || p.prepares != 1 || p.completes != 1 || len(p.blocks) != 0 {
		t.Errorf("repeated Commit = %+v, %v; %+v", again, err, p)
	}
	rec := store.Committed(s.config.GetRunID(), "loader")
	if rec == nil || len(rec.Tables) != 2 || len(jobs) != 2 {
		t.Fatalf("record = %+v, %d jobs", rec, len(jobs))
	}
	for i, table := range []string{"raw.replace", "raw.append"} {
		job := jobs[i]
		if job.Key != commitproto.CommitKey(rec.IntentID, table) || job.TableUUID == uuid.Nil {
			t.Errorf("%s: job %+v", table, job)
		}
		if rec.Tables[i].Table != table || rec.Tables[i].SnapshotID != 77 || rec.Tables[i].Rows != int64(i) {
			t.Errorf("result = %+v", rec.Tables[i])
		}
		for k, v := range map[string]string{"pipeline": "daily", "component": "loader", "intent-id": rec.IntentID.String(),
			"run-id": s.config.GetRunID(), "write-mode": []string{"replace", "append"}[i]} {
			if job.Props["datuplet."+k] != v {
				t.Errorf("%s: datuplet.%s = %q, want %q", table, k, job.Props["datuplet."+k], v)
			}
		}
	}
}

func TestCommitPrepareFails(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		code codes.Code
		want string
	}{
		"stale":     {&commitproto.Refusal{Kind: commitproto.KindStaleEpoch, Message: "replaced"}, codes.Aborted, "nothing was committed: replaced"},
		"cancelled": {&commitproto.Refusal{Kind: commitproto.KindRunFinished, Message: "cancelled"}, codes.Aborted, "nothing was committed"},
		"too large": {&commitproto.Refusal{Kind: commitproto.KindInvalidRequest, Message: "large"}, codes.FailedPrecondition, "nothing was committed"},
		"no answer": {fmt.Errorf("%w: refused", errNoAnswer), codes.Unavailable, "may have been recorded"},
	} {
		s, p := protocolServer(t, memproto.New())
		commits := recordCommits(s)
		p.prepareErr = tc.err
		writeAndClose(t, s, "append")
		if _, err := commit(s); status.Code(err) != tc.code || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Commit = %v, want %v %q", name, err, tc.code, tc.want)
		}
		if _, err := commit(s); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("%s: repeated Commit = %v", name, err)
		}
		if len(commits()) != 0 || p.prepares != 1 || p.completes+len(p.blocks) != 0 {
			t.Errorf("%s: commits %q, calls %+v", name, commits(), p)
		}
	}
}

// What happens to a prepared intent whose tables are not all committed.
func TestCommitFailsAfterPrepare(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		blocked bool
	}{
		"not applicable": {notApplicable(), true},
		"unknown":        {fmt.Errorf("%w: %w", errCommitUnknown, notApplicable()), false},
		"passing error":  {errors.New("connection refused"), false},
		"denied":         {catalog.ErrNoSuchTable, false},
		"file gone": {unreadableFile(t, "<ListBucketResult><Name>b</Name><Prefix>t/a.parquet</Prefix>"+
			"<KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>"), true},
		"file not listed by an empty answer": {unreadableFile(t, ""), false},
	} {
		store := memproto.New()
		s, p := protocolServer(t, store)
		s.setCommitPoolForTest(testPool(t, 2, func(_ context.Context, table string) error {
			if table == "append" {
				return tc.err
			}
			return nil
		}))
		writeAndClose(t, s, "replace")
		writeAndClose(t, s, "append")
		resp, err := commit(s)
		if err != nil || resp.Success || tableStatuses(resp)["raw.replace"] != pb.TableCommitResult_STATUS_COMMITTED {
			t.Errorf("%s: Commit = %+v, %v", name, resp, err)
			continue
		}
		in, reason := store.Unresolved("loader")
		if in == nil || (reason != "") != tc.blocked || len(p.blocks) != 0 != tc.blocked || p.completes != 0 {
			t.Errorf("%s: intent %+v blocked %q, calls %+v", name, in, reason, p)
		}
		want := "the next attempt or run of this component carries out commit " + in.IntentID.String()
		if tc.blocked {
			want = "`datuplet pipeline state daily --component loader --abandon`"
		}
		if !strings.Contains(resp.Error, want) {
			t.Errorf("%s: error %q, want %q", name, resp.Error, want)
		}
	}
}

// A cancelled run can no longer see its tables: that does not block the intent.
func TestCommitCancelledAfterPrepare(t *testing.T) {
	store := memproto.New()
	s, p := protocolServer(t, store)
	pool := testPool(t, 1, func(context.Context, string) error { return notApplicable() })
	s.setCommitPoolForTest(pool)
	writeAndClose(t, s, "append")
	p.afterPrepare = pool.Cancel
	if resp, err := commit(s); err == nil && resp.Success {
		t.Errorf("Commit = %+v", resp)
	}
	if in, reason := store.Unresolved("loader"); in == nil || reason != "" {
		t.Errorf("intent %+v, blocked %q", in, reason)
	}
}

// Tables are committed, but the end was not recorded: Commit does not succeed.
func TestCommitCompleteFails(t *testing.T) {
	store := memproto.New()
	s, p := protocolServer(t, store)
	recordCommits(s)
	p.completeErr = &commitproto.Refusal{Kind: commitproto.KindStaleEpoch, Message: "replaced"}
	writeAndClose(t, s, "append")
	resp, err := commit(s)
	if err != nil || resp.Success || !strings.Contains(resp.Error, "finds the tables committed") {
		t.Errorf("Commit = %+v, %v", resp, err)
	}
	if in, reason := store.Unresolved("loader"); in == nil || reason != "" {
		t.Errorf("intent %+v, blocked %q", in, reason)
	}
}

// Another attempt of the run replaced this one.
func TestCommitOfReplacedAttempt(t *testing.T) {
	store := memproto.New()
	s, _ := protocolServer(t, store)
	commits := recordCommits(s)
	writeAndClose(t, s, "append")
	if _, err := store.Session(s.config.GetRunID(), "loader", false).Begin(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := commit(s); status.Code(err) != codes.Aborted || len(commits()) != 0 {
		t.Errorf("Commit = %v, commits %q", err, commits())
	}
}

// A preview commits to its scratch tables and records nothing.
func TestPreviewNeverPrepares(t *testing.T) {
	s, _, commits := barrierServer(t)
	s.config.Preview = &PreviewConfig{}
	p := &testProtocol{commitProtocol: memproto.New().Session(s.config.GetRunID(), "loader", true)}
	s.protocol = p
	if err := s.begin(context.Background()); err != nil {
		t.Fatal(err)
	}
	writeAndClose(t, s, "replace")
	if resp, err := commit(s); err != nil || !resp.Success || len(commits()) != 1 || p.prepares+p.completes+len(p.blocks) != 0 {
		t.Errorf("Commit = %+v, %v; commits %q, calls %+v", resp, err, commits(), p)
	}
}

// beginner answers a begin.
type beginner struct {
	commitProtocol
	begin func(ctx context.Context) (*commitproto.BeginResponse, error)
}

func (b beginner) Begin(ctx context.Context) (*commitproto.BeginResponse, error) { return b.begin(ctx) }

// Which failures of begin the user has to fix.
func TestBeginFailures(t *testing.T) {
	for kind, user := range map[string]bool{
		commitproto.KindIntentBlocked: true, commitproto.KindUnknownComponent: true,
		commitproto.KindComponentHeld: false, commitproto.KindRunFinished: false, commitproto.KindUnauthorized: false,
	} {
		s, _, _ := barrierServer(t)
		s.config.ComponentName, s.config.PipelineName = "loader", "daily"
		s.protocol = beginner{begin: func(context.Context) (*commitproto.BeginResponse, error) {
			return nil, &commitproto.Refusal{Kind: kind, Message: "refused: " + kind}
		}}
		err := s.beginSession()
		gate := NewBootGate()
		gate.Fail(SanitizeBootError(err, ""))
		want := codes.Unavailable
		if user {
			want = codes.FailedPrecondition
		}
		if got := gate.wait(context.Background()); status.Code(got) != want || !strings.Contains(got.Error(), "refused: "+kind) {
			t.Errorf("%s: the component gets %v, want %v", kind, got, want)
		}
		if kind == commitproto.KindIntentBlocked && !strings.Contains(err.Error(), "datuplet pipeline state daily --component loader --abandon") {
			t.Errorf("err = %v", err)
		}
	}
	// Whether a run is a preview decides where it writes.
	s, _, _ := barrierServer(t)
	s.protocol = memproto.New().Session("r", "c", true)
	if err := s.begin(context.Background()); err == nil {
		t.Error("a preview is accepted by the gateway of a run")
	}
}

// A cancel ends a begin that waits.
func TestBeginEndsWithCancel(t *testing.T) {
	s := &ServerV2{config: &Config{PodAnnotationsPath: filepath.Join(t.TempDir(), "annotations"), CancelPollInterval: 5 * time.Millisecond}}
	if err := os.WriteFile(s.config.PodAnnotationsPath, []byte(CancelAnnotationKey+"=\"true\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	s.protocol = beginner{begin: func(ctx context.Context) (*commitproto.BeginResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	if err := s.beginSession(); !errors.Is(err, errRunCancelled) {
		t.Errorf("err = %v", err)
	}
}

// A retry of a run writes other files than the attempt before.
func TestAttemptsNameFilesApart(t *testing.T) {
	seen := map[string]bool{}
	for range 2 {
		s, p := newWriteTestServer(t, &Config{})
		writeRows(t, s, "orders", 1)
		seen[p.writers[0].spec.FilePrefix] = true
	}
	if len(seen) != 2 {
		t.Errorf("file prefixes = %v", seen)
	}
}
