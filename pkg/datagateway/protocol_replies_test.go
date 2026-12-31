package datagateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// answering is a protocolClient that gets the answers in turn, the last one for
// good.
func answering(t *testing.T, code int, bodies ...string) *protocolClient {
	t.Helper()
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		w.Write([]byte(bodies[min(n, len(bodies)-1)])) //nolint:errcheck
		n++
	}))
	t.Cleanup(srv.Close)
	return clientFor(srv.URL)
}

// A 200 that does not acknowledge the request says nothing about its outcome:
// it is asked for again, and then unknown.
func TestProtocolClientValidatesReplies(t *testing.T) {
	ctx := context.Background()
	id, run := uuid.New(), uuid.New()
	keys := func(id uuid.UUID, names ...string) string {
		var out []string
		for _, n := range names {
			out = append(out, fmt.Sprintf("%q:%q", n, commitproto.CommitKey(id, n)))
		}
		return "{" + strings.Join(out, ",") + "}"
	}
	table := func(name string) commitproto.TableIntent {
		return commitproto.TableIntent{Namespace: "raw", Table: name, TableUUID: uuid.New(), Mode: "append", Files: []commitproto.File{}}
	}
	intent := &commitproto.Intent{Tables: []commitproto.TableIntent{table("a"), table("b")}}
	prepare := func(c *protocolClient) error {
		_, err := c.Prepare(ctx, commitproto.PrepareRequest{Epoch: 3, Intent: intent})
		return err
	}
	begin := func(c *protocolClient) error { _, err := c.Begin(ctx); return err }
	complete := func(c *protocolClient) error { return c.Complete(ctx, commitproto.CompleteRequest{}) }
	block := func(c *protocolClient) error { return c.Block(ctx, commitproto.BlockRequest{}) }
	prepared := func(id uuid.UUID, epoch int, keys string) string {
		return fmt.Sprintf(`{"intent_id":%q,"epoch":%d,"commit_keys":%s}`, id, epoch, keys)
	}
	recover := func(id, run uuid.UUID, epoch int, keys string) string {
		return fmt.Sprintf(`{"epoch":3,"recover":{"intent_id":%q,"run_id":%q,"epoch":%d,"commit_keys":%s,"intent":{"tables":[%s]}}}`, id, run, epoch, keys, validTable)
	}
	goodRecover := recover(id, run, 2, keys(id, "raw.a"))
	check := func(c *protocolClient) error {
		return c.Check(ctx, commitproto.CheckRequest{Epoch: 3, IntentID: id})
	}
	good := prepared(id, 3, keys(id, "raw.a", "raw.b"))
	for name, tc := range map[string]struct {
		call func(*protocolClient) error
		body string
		ok   bool
	}{
		"prepare":                        {prepare, good, true},
		"prepare: null":                  {prepare, `null`, false},
		"prepare: empty":                 {prepare, `{}`, false},
		"prepare: nil id":                {prepare, prepared(uuid.Nil, 3, keys(uuid.Nil, "raw.a", "raw.b")), false},
		"prepare: another epoch":         {prepare, prepared(id, 4, keys(id, "raw.a", "raw.b")), false},
		"prepare: no keys":               {prepare, prepared(id, 3, `{}`), false},
		"prepare: a key missing":         {prepare, prepared(id, 3, keys(id, "raw.a")), false},
		"prepare: a key too many":        {prepare, prepared(id, 3, keys(id, "raw.a", "raw.b", "raw.c")), false},
		"prepare: another table's key":   {prepare, prepared(id, 3, keys(id, "raw.a", "raw.c")), false},
		"prepare: another intent's keys": {prepare, prepared(id, 3, keys(run, "raw.a", "raw.b")), false},
		"complete":                       {complete, `{"ok":true}`, true},
		"check":                          {check, `{"ok":true}`, true},
		"check: not ok":                  {check, `{"ok":false}`, false},
		"check: empty":                   {check, `{}`, false},
		"check: null":                    {check, `null`, false},
		"complete: not ok":               {complete, `{"ok":false}`, false},
		"complete: null":                 {complete, `null`, false},
		"block: empty":                   {block, `{}`, false},
		"begin":                          {begin, `{"epoch":1}`, true},
		"begin: empty":                   {begin, `{}`, false},
		"begin: null":                    {begin, `null`, false},
		"begin: preview":                 {begin, `{"preview":true}`, true},
		"begin: committed":               {begin, fmt.Sprintf(`{"already_committed":{"intent_id":%q}}`, id), true},
		"begin: committed without id":    {begin, `{"already_committed":{}}`, false},
		"begin: committed and recover":   {begin, strings.Replace(goodRecover, `{"epoch":3`, fmt.Sprintf(`{"already_committed":{"intent_id":%q}`, id), 1), false},
		"begin: committed with an epoch": {begin, fmt.Sprintf(`{"epoch":3,"already_committed":{"intent_id":%q}}`, id), false},
		"begin: committed preview":       {begin, fmt.Sprintf(`{"preview":true,"already_committed":{"intent_id":%q}}`, id), false},
		"begin: preview and recover":     {begin, strings.Replace(goodRecover, `"epoch":3`, `"preview":true`, 1), false},
		"begin: preview with an epoch":   {begin, `{"epoch":3,"preview":true}`, false},
		"recover":                        {begin, goodRecover, true},
		"recover: an empty replace":      {begin, strings.Replace(goodRecover, validTable, validReplace, 1), true},
		"recover: with a state":          {begin, strings.Replace(goodRecover, `"run_id"`, `"state":"completed","run_id"`, 1), false},
		"recover: nil id":                {begin, recover(uuid.Nil, run, 2, keys(uuid.Nil, "raw.a")), false},
		"recover: nil run":               {begin, recover(id, uuid.Nil, 2, keys(id, "raw.a")), false},
		"recover: our epoch":             {begin, recover(id, run, 3, keys(id, "raw.a")), false},
		"recover: other keys":            {begin, recover(id, run, 2, keys(id, "raw.b")), false},
	} {
		err := tc.call(answering(t, http.StatusOK, tc.body))
		if (err == nil) != tc.ok || !tc.ok && !errors.Is(err, errNoAnswer) {
			t.Errorf("%s: %v, want ok = %v", name, err, tc.ok)
		}
	}
	// What a bad answer left is not part of the next one.
	if err := prepare(answering(t, http.StatusOK, prepared(id, 3, keys(id, "raw.a", "raw.c")), good)); err != nil {
		t.Errorf("a good answer after a bad one: %v", err)
	}
}

// validTable is a table of a stored intent.
const validTable = `{"namespace":"raw","table":"a","table_uuid":"aaaaaaaa-0000-0000-0000-000000000001","mode":"append","schema_id":0,` +
	`"files":[{"path":"s3://b/a.parquet","content":"data","spec_id":0,"rows":1,"bytes":9}]}`

// validReplace is one that empties the table.
const validReplace = `{"namespace":"raw","table":"a","table_uuid":"aaaaaaaa-0000-0000-0000-000000000001","mode":"replace","schema_id":0,"files":[]}`

// An intent that lacks what its commit needs is neither committed nor blocked:
// the table is not known to be another one.
func TestMalformedRecovery(t *testing.T) {
	id := uuid.New()
	for name, change := range map[string][2]string{
		"no uuid":      {`"table_uuid":"aaaaaaaa-0000-0000-0000-000000000001",`, ``},
		"nil uuid":     {`aaaaaaaa-0000-0000-0000-000000000001`, uuid.Nil.String()},
		"no mode":      {`"mode":"append",`, ``},
		"unknown mode": {`"mode":"append"`, `"mode":"merge"`},
		"no key":       {`"mode":"append"`, `"mode":"upsert"`},
		"no schema id": {`"schema_id":0,`, ``},
		"null schema":  {`"schema_id":0`, `"schema_id":null`},
		"no spec id":   {`"spec_id":0,`, ``},
		"no layout":    {`"schema_id":0`, `"schema_id":0,"declares_spec":true`},
		"no files":     {validReplace, strings.Replace(validReplace, `,"files":[]`, ``, 1)},
		"null files":   {validReplace, strings.Replace(validReplace, `[]`, `null`, 1)},
	} {
		valid := validTable
		if change[0] == validReplace {
			valid = validReplace
		}
		table := strings.Replace(valid, change[0], change[1], 1)
		if table == valid {
			t.Fatalf("%s changes nothing", name)
		}
		var ops []string
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			op := path.Base(r.URL.Path)
			if op != "begin" {
				ops = append(ops, op)
			}
			fmt.Fprintf(w, `{"epoch":3,"recover":{"intent_id":%q,"run_id":%q,"epoch":2,"commit_keys":{"raw.a":%q},"intent":{"tables":[%s]}}}`,
				id, run1, commitproto.CommitKey(id, "raw.a"), table)
		}))
		commits := 0
		s, _ := attempt(t, memproto.New(), run1, func(context.Context, catalog.Catalog, CommitJob) (*icebergjob.CommitResult, error) {
			commits++
			return nil, notApplicable() // as a table with another UUID is
		})
		s.protocol = clientFor(api.URL)
		err := s.beginSession()
		api.Close()
		if err == nil || bootCode(err) != codes.Unavailable || commits != 0 || len(ops) != 0 {
			t.Errorf("%s: begin = %v (%v); %d commits, then asked for %q", name, err, bootCode(err), commits, ops)
		}
	}
}

// Without the affirmative answer to the check right before it, a commit is not
// made, and the intent stays as it is.
func TestCommitNeedsAnAffirmativeCheck(t *testing.T) {
	for name, tc := range map[string]struct {
		code int
		body string
	}{
		"invalid request":        {400, `{"kind":"invalid_request","error":"request body: unexpected EOF"}`},
		"malformed refusal":      {400, `{"kind":"invalid_request","error":5}`},
		"refusal and more":       {400, `{"kind":"invalid_request","error":"x"} {}`},
		"stale":                  {409, `{"kind":"stale_epoch","error":"x"}`},
		"completed":              {409, `{"kind":"intent_completed","error":"x"}`},
		"no such route":          {404, `404 page not found`},
		"ok with a wrong status": {409, `{"ok":true}`},
		"not ok":                 {200, `{"ok":false}`},
		"empty":                  {200, `{}`},
		"null":                   {200, `null`},
		"no body":                {200, ``},
		"ok and more":            {200, `{"ok":true,"kind":"stale_epoch"}`},
		"down":                   {503, ``},
	} {
		store := memproto.New()
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if path.Base(r.URL.Path) == "check" {
				w.WriteHeader(tc.code)
				w.Write([]byte(tc.body)) //nolint:errcheck
				return
			}
			store.ServeHTTP(w, r)
		}))
		tables := &fakeTables{}
		s, _ := attempt(t, store, run1, func(ctx context.Context, cat catalog.Catalog, job CommitJob) (*icebergjob.CommitResult, error) {
			if err := job.Before(ctx); err != nil {
				return nil, err
			}
			return tables.commit(ctx, cat, job)
		})
		c := newProtocolClient(api.URL+jwksPath, "tok", run1, "loader")
		c.retryFor, c.heldFor, c.minBackoff = 100*time.Millisecond, 100*time.Millisecond, time.Millisecond
		s.protocol = c
		if err := s.begin(context.Background()); err != nil {
			t.Fatal(err)
		}
		writeAndClose(t, s, "append")
		resp, err := commit(s)
		api.Close()
		if err != nil || resp.Success || len(tables.commits) != 0 {
			t.Errorf("%s: Commit = %+v, %v; %d commits", name, resp, err, len(tables.commits))
		}
		if in, reason := store.Unresolved("loader"); in == nil || reason != "" {
			t.Errorf("%s: intent %+v, blocked %q", name, in, reason)
		}
	}
}

// A body that is not an ErrorResponse has no kind.
func TestMalformedRefusalHasNoKind(t *testing.T) {
	for _, body := range []string{`{"kind":"stale_epoch","error":5}`, `{"kind":"component_held","error":"x"`, `{"kind":"stale_epoch","error":"x","ok":true}`} {
		err := answering(t, http.StatusConflict, body).Complete(context.Background(), commitproto.CompleteRequest{})
		var refusal *commitproto.Refusal
		if !errors.As(err, &refusal) || refusal.Kind != "" {
			t.Errorf("%s: %v, kind %q", body, err, commitproto.KindOf(err))
		}
	}
}

// The commit may be recorded when the answer to its prepare is malformed: it is
// not made, and the next attempt carries it out.
func TestCommitAfterMalformedPrepare(t *testing.T) {
	store := memproto.New()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/prepare") {
			store.ServeHTTP(httptest.NewRecorder(), r)
			w.Write([]byte(`{}`)) //nolint:errcheck
			return
		}
		store.ServeHTTP(w, r)
	}))
	defer api.Close()
	s, _, commits := barrierServer(t)
	c := newProtocolClient(api.URL+jwksPath, "tok", run1, "loader")
	c.retryFor, c.minBackoff = 100*time.Millisecond, time.Millisecond
	s.config.RunID, s.config.ComponentName, s.protocol, s.begun = run1, "loader", c, nil
	if err := s.begin(context.Background()); err != nil {
		t.Fatal(err)
	}
	writeAndClose(t, s, "append")
	if _, err := commit(s); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "may have been recorded") {
		t.Errorf("Commit = %v", err)
	}
	if in, reason := store.Unresolved("loader"); in == nil || reason != "" || len(commits()) != 0 {
		t.Errorf("intent %+v, blocked %q, commits %q", in, reason, commits())
	}
}

// The token is in no text about a struct that holds it, nor in what is
// returned of a remote answer.
func TestRunTokenIsRedacted(t *testing.T) {
	const token = "tok-e.n"
	c := newProtocolClient("http://api"+jwksPath, token, "run", "c")
	res, err := lakekeeper.NewResolver("http://lk", "wh", token, "p")
	if err != nil {
		t.Fatal(err)
	}
	s := &ServerV2{config: &Config{RunID: "run"}, protocol: c, runToken: token}
	for _, v := range []any{c, *c, s, res, *res, BootInfo{Token: token}, &BootInfo{Token: token}, struct{ P commitProtocol }{c}} {
		for _, verb := range []string{"%v", "%+v", "%s", "%#v"} {
			if got := fmt.Sprintf(verb, v); strings.Contains(got, token) {
				t.Errorf("%s of %T: %s", verb, v, got)
			}
		}
	}
	long := strings.Repeat("ü", maxRemoteMessage)
	for name, body := range map[string]string{
		"refusal":  `{"kind":"stale_epoch","error":"Bearer ` + token + ` ` + long + `"}`,
		"tail cut": `{"kind":"stale_epoch","error":"` + strings.Repeat("x", maxRemoteMessage-3) + token + `"}`,
	} {
		c := answering(t, http.StatusConflict, body)
		c.token = token
		err := c.Complete(context.Background(), commitproto.CompleteRequest{})
		if commitproto.KindOf(err) != commitproto.KindStaleEpoch || strings.Contains(err.Error(), "tok") || len(err.Error()) > maxRemoteMessage+200 {
			t.Errorf("%s: %d bytes: %.200v", name, len(err.Error()), err)
		}
	}
	cut := answering(t, http.StatusOK, `{"`+token+`":1`+long)
	cut.token = token
	if err := cut.Complete(context.Background(), commitproto.CompleteRequest{}); err == nil || strings.Contains(err.Error(), token) || len(err.Error()) > maxRemoteMessage+200 {
		t.Errorf("malformed answer: %.300v", err)
	}
}

// With a run token the commits are recorded at pipeline-api, so there must be a
// catalog that they are made in.
func TestRunTokenNeedsACatalog(t *testing.T) {
	const kid, runID = "k", "run-without-catalog"
	key := rfc017GenKey(t)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(rfc017MakeJWKS(kid, &key.PublicKey)) //nolint:errcheck
	}))
	defer api.Close()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(rfc017MintToken(t, key, kid, runID, "wh", "proj")), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RUN_ID", runID)
	for _, dir := range []string{"", t.TempDir()} {
		_, err := NewServerV2(&Config{RunID: runID, RunTokenPath: tokenFile, PipelineAPIJWKSURL: api.URL, LocalDataDir: dir}, fakeFactory(newFakeDataPlane()))
		if err == nil || !strings.Contains(err.Error(), "LakekeeperURL is empty") {
			t.Errorf("NewServerV2 = %v", err)
		}
	}
}

// Without a pool commits are only pretended for a LocalDataDir: a recovery must
// not report a commit that nothing made.
func TestNoCommitIsPretended(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	unfinished(t, store, tables)
	s, p := attempt(t, store, run1, tables.commit)
	s.commitPool, s.config.LocalDataDir = nil, ""
	if err := s.beginSession(); err == nil || IsAlreadyCommitted(err) {
		t.Errorf("begin = %v", err)
	}
	if in, reason := store.Unresolved("loader"); in == nil || reason != "" || p.completes != 0 {
		t.Errorf("intent %+v, blocked %q, %d completes", in, reason, p.completes)
	}
}

// Before each commit pipeline-api is asked whether the intent is still this
// gateway's to carry out.
func TestJobsAskBeforeTheCommit(t *testing.T) {
	ctx := context.Background()
	job := func(store *memproto.Store) (CommitJob, *ServerV2) {
		var got CommitJob
		tables := &fakeTables{}
		s, _ := attempt(t, store, run1, func(_ context.Context, _ catalog.Catalog, j CommitJob) (*icebergjob.CommitResult, error) {
			got = j
			return tables.commit(ctx, nil, j)
		})
		tables.err = map[string]error{"append": errors.New("connection refused")}
		if err := s.begin(ctx); err != nil {
			t.Fatal(err)
		}
		writeAndClose(t, s, "append")
		if _, err := commit(s); err != nil {
			t.Fatal(err)
		}
		return got, s
	}

	store := memproto.New()
	stale, _ := job(store)
	if err := stale.Before(ctx); err != nil {
		t.Errorf("the intent is unresolved: %v", err)
	}
	if in, reason := store.Unresolved("loader"); in == nil || reason != "" {
		t.Fatalf("asking resolved the intent: %+v, blocked %q", in, reason)
	}
	// Another attempt began.
	if _, err := store.Session(run1, "loader", false).Begin(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stale.Before(ctx); commitproto.KindOf(err) != commitproto.KindStaleEpoch {
		t.Errorf("after another begin: %v", err)
	}
	// It finished the commit.
	s, _ := attempt(t, store, run1, (&fakeTables{}).commit)
	if err := s.beginSession(); !IsAlreadyCommitted(err) {
		t.Fatal(err)
	}
	if err := stale.Before(ctx); err == nil || !strings.Contains(err.Error(), "carried out by another attempt") {
		t.Errorf("after the recovery: %v", err)
	}
	// It is blocked.
	store = memproto.New()
	stale, s = job(store)
	in, _ := store.Unresolved("loader")
	if err := s.protocol.Block(ctx, commitproto.BlockRequest{Epoch: s.begun.Epoch, IntentID: in.IntentID, Reason: "x"}); err != nil {
		t.Fatal(err)
	}
	if err := stale.Before(ctx); commitproto.KindOf(err) != commitproto.KindIntentBlocked {
		t.Errorf("after a block: %v", err)
	}
}

// What does not fit into the record of a commit fails while it is written.
func TestRecordSizeFailsTheWrite(t *testing.T) {
	for limit, fill := range map[string]struct{ files, bytes int }{
		"100000 files":   {files: commitproto.MaxFiles - 1},
		"16777216 bytes": {bytes: commitproto.MaxPrepareBytes - 250},
	} {
		s, _, commits := barrierServer(t)
		s.recordSize.files, s.recordSize.bytes = fill.files, fill.bytes
		writeAndClose(t, s, "replace")
		_, err := closeWriter(s, writeRows(t, s, "append", 1))
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), limit) {
			t.Errorf("CloseWriter = %v, want it to name %s", err, limit)
		}
		commitRefused(t, s, commits, "raw.append")
	}
	r := &recordSize{values: commitproto.MaxPartitionValues}
	if err := r.add(WrittenFile{Partition: map[int]any{1000: int32(1)}}, nil, nil); err == nil || !strings.Contains(err.Error(), "400000 partition values") {
		t.Errorf("add = %v", err)
	}
	// A preview's commit is not recorded.
	s, p, _ := barrierServer(t)
	s.config.Preview = &PreviewConfig{}
	writeRows(t, s, "replace", 1)
	if p.writers[0].spec.OnFile != nil {
		t.Error("the files of a preview are counted")
	}
}
