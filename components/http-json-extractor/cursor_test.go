package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"google.golang.org/grpc"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

func TestCursorValues(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want int
	}{
		{"9", "10", -1},
		{"1.5", "1.50", 0},
		{"9007199254740993", "9007199254740992", 1}, // beyond float64
		{"2026-01-01T10:00:00+02:00", "2026-01-01T09:00:00Z", -1},
		{"2026-01-01T09:00:00.5Z", "2026-01-01T09:00:00Z", 1},
		{"2026-01-01T09:00:00.000000001Z", "2026-01-01T09:00:00Z", 1},
		{"1" + strings.Repeat("0", 80), "1" + strings.Repeat("0", 79) + "1", -1}, // beyond 256 bits
		{"1e80", "1" + strings.Repeat("0", 80), 0},
		{"0.1", "1e-1", 0},
		{"-1e1000", "1e-1000", -1},
	} {
		a, errA := parseCursorValue(tc.a)
		b, errB := parseCursorValue(tc.b)
		if errA != nil || errB != nil {
			t.Fatal(errA, errB)
		}
		if got, err := a.compare(b); err != nil || got != tc.want {
			t.Errorf("compare(%s, %s) = %d, %v, want %d", tc.a, tc.b, got, err, tc.want)
		}
	}
	for s, want := range map[string]string{
		"": "neither a number", "2026-01-01": "neither a number", "abc": "neither a number", "Inf": "neither a number", "0x10": "neither a number", "1/3": "neither a number",
		"2026-01-01T09:00:00.0000000001Z": "more than 9 digits",
		strings.Repeat("7", 129):          "longer than 128",
		"1e1001":                          "exponent", "1e-1001": "exponent", "1e99999999999999999999": "exponent",
	} {
		if _, err := parseCursorValue(s); err == nil || !strings.Contains(err.Error(), want) || s != "" && strings.Contains(err.Error(), s) {
			t.Errorf("parseCursorValue(%q) = %v, want %q", s, err, want)
		}
	}
}

// cursorGateway keeps the state the way the real one does: what SetState sets is
// stored by Commit. A full refresh starts from none and, if there was one,
// replaces the table.
type cursorGateway struct {
	pb.UnimplementedDataGatewayServer
	mu               sync.Mutex
	config, chunkURL string
	defaulted        []string
	columns          []*pb.ColumnConfig
	fullRefresh      bool
	stored, pending  map[string]json.RawMessage
	staged, table    []string // the rows, as text of their first column
	commits          int
	logs             strings.Builder
}

func (g *cursorGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pending, g.staged = nil, nil // a new attempt
	return &pb.ComponentConfig{Config: []byte(g.config), DefaultedModeOutputs: g.defaulted,
		OutputConfig: &pb.OutputConfig{Tables: []*pb.TableOutputConfig{{Bucket: "raw", Name: "t", WriteMode: "append", Columns: g.columns}}}}, nil
}

func (g *cursorGateway) GetState(context.Context, *pb.GetStateRequest) (*pb.GetStateResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	state := g.stored
	if g.fullRefresh || state == nil {
		state = map[string]json.RawMessage{}
	}
	raw, err := json.Marshal(state)
	return &pb.GetStateResponse{State: raw}, err
}

func (g *cursorGateway) SetState(_ context.Context, req *pb.SetStateRequest) (*pb.SetStateResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.pending == nil && !g.fullRefresh {
		g.pending = maps.Clone(g.stored)
	}
	if g.pending == nil {
		g.pending = map[string]json.RawMessage{}
	}
	g.pending[req.Key] = req.Value
	return &pb.SetStateResponse{}, nil
}

func (g *cursorGateway) OpenWriter(context.Context, *pb.OpenWriterRequest) (*pb.OpenWriterResponse, error) {
	return &pb.OpenWriterResponse{WriterId: "w1", HttpEndpoint: g.chunkURL, Bucket: "raw", Table: "t"}, nil
}

func (g *cursorGateway) CloseWriter(context.Context, *pb.CloseWriterRequest) (*pb.CloseWriterResponse, error) {
	return &pb.CloseWriterResponse{}, nil
}

func (g *cursorGateway) Commit(context.Context, *pb.CommitRequest) (*pb.CommitResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.fullRefresh && len(g.stored) > 0 {
		g.table, g.stored = nil, nil
	}
	g.table = append(g.table, g.staged...)
	if g.pending != nil {
		g.stored = g.pending
	}
	g.commits++
	return &pb.CommitResponse{Success: true, Buckets: []*pb.BucketCommitResult{{Bucket: "raw", Tables: []*pb.TableCommitResult{{Bucket: "raw", Table: "t", RowsAdded: int64(len(g.staged))}}}}}, nil
}

func (g *cursorGateway) Log(_ context.Context, req *pb.LogRequest) (*pb.LogResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.logs.WriteString(req.Message + "\n")
	return &pb.LogResponse{}, nil
}

func (g *cursorGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rd, err := ipc.NewReader(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rd.Release()
	g.mu.Lock()
	defer g.mu.Unlock()
	for rd.Next() {
		for i := range int(rd.Record().NumRows()) {
			g.staged = append(g.staged, rd.Record().Column(0).ValueStr(i))
		}
	}
	_, _ = io.WriteString(w, `{}`)
}

// source serves the ids above since, two per page when asked for pages.
type source struct {
	mu      sync.Mutex
	ids     []int
	queries []string
	fail    string // the page that answers 500
}

func (s *source) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := r.URL.Query()
	s.queries = append(s.queries, r.URL.RawQuery)
	if s.fail != "" && q.Get("page") == s.fail {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	since, _ := strconv.Atoi(q.Get("since"))
	records := []string{}
	for _, id := range s.ids {
		if id > since {
			records = append(records, fmt.Sprintf(`{"meta":{"id":%d}}`, id))
		}
	}
	if page, _ := strconv.Atoi(q.Get("page")); page > 0 {
		from := min((page-1)*2, len(records))
		records = records[from:min(from+2, len(records))]
	}
	fmt.Fprintf(w, "[%s]", strings.Join(records, ","))
}

// cursorHarness runs the component as a process against a gateway and an API.
type cursorHarness struct {
	*cursorGateway
	t    *testing.T
	addr string
	api  string
}

func newCursorHarness(t *testing.T, api http.Handler) *cursorHarness {
	apiServer := httptest.NewServer(api)
	t.Cleanup(apiServer.Close)
	g := &cursorGateway{}
	chunks := httptest.NewServer(g)
	t.Cleanup(chunks.Close)
	g.chunkURL = chunks.URL
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterDataGatewayServer(gs, g)
	go gs.Serve(lis) //nolint:errcheck
	t.Cleanup(gs.Stop)
	return &cursorHarness{g, t, lis.Addr().String(), apiServer.URL}
}

// run returns the exit code and everything the component printed or logged.
func (h *cursorHarness) run(config string) (int, string) {
	h.t.Helper()
	h.mu.Lock()
	h.config = config
	h.logs.Reset()
	h.mu.Unlock()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCursorRuns$")
	cmd.Env = append(os.Environ(), "DATUPLET_TEST_MAIN=1", "DATUPLET_GATEWAY_ADDR="+h.addr)
	out, _ := cmd.CombinedOutput()
	h.mu.Lock()
	defer h.mu.Unlock()
	return cmd.ProcessState.ExitCode(), string(out) + h.logs.String()
}

type cursorRun struct {
	exit    int
	out     string
	staged  []string
	commits int
	queries []string
	cursor  string
}

// runIDs runs the component with the cursor on the ids of src.
func (h *cursorHarness) runIDs(src *source, extra string) cursorRun {
	h.t.Helper()
	src.mu.Lock()
	src.queries = nil
	src.mu.Unlock()
	before := h.commits
	exit, out := h.run(fmt.Sprintf(`{"url":%q,"table_name":"t","cursor":{"field":"meta.id","param":"since"}%s}`, h.api+"?kind=a", extra))
	h.mu.Lock()
	defer h.mu.Unlock()
	src.mu.Lock()
	defer src.mu.Unlock()
	return cursorRun{exit, out, h.staged, h.commits - before, src.queries, string(h.stored["cursor"])}
}

func rowsOf(ids ...int) []string {
	var rows []string
	for _, id := range ids {
		rows = append(rows, fmt.Sprintf(`{"id":%d}`, id))
	}
	return rows
}

func storedID(id int) string {
	if id == 0 {
		return ""
	}
	return fmt.Sprintf(`{"field":"meta.id","value":"%d"}`, id)
}

func TestCursorRuns(t *testing.T) {
	if os.Getenv("DATUPLET_TEST_MAIN") != "" {
		main()
		return
	}
	src := &source{}
	h := newCursorHarness(t, src)
	// check compares a run. One that fails commits nothing, whatever it staged.
	check := func(name string, got cursorRun, exit int, staged []string, cursor int, queries ...string) {
		t.Helper()
		commits := 1
		if exit != 0 {
			commits = 0
		}
		if got.exit != exit || got.commits != commits || !slices.Equal(got.staged, staged) || got.cursor != storedID(cursor) || !slices.Equal(got.queries, queries) {
			t.Errorf("%s: exit %d, %d commits, staged %s, cursor %s, queries %q; want %d, %d, %s, %s, %q\n%s",
				name, got.exit, got.commits, got.staged, got.cursor, got.queries, exit, commits, staged, storedID(cursor), queries, got.out)
		}
	}

	src.ids = []int{3, 10, 9} // the largest is not the last
	check("first", h.runIDs(src, ""), 0, rowsOf(3, 10, 9), 10, "kind=a")
	src.ids = append(src.ids, 12, 11)
	check("second", h.runIDs(src, ""), 0, rowsOf(12, 11), 12, "kind=a&since=10")
	check("nothing new", h.runIDs(src, ""), 0, nil, 12, "kind=a&since=12")

	paged := `,"pagination":{"type":"page","param":"page","page_size":2}`
	src.ids = append(src.ids, 13, 14, 15)
	src.fail = "2"
	check("failed run", h.runIDs(src, paged), 1, rowsOf(13, 14), 12, "kind=a&page=1&since=12", "kind=a&page=2&since=12")
	src.fail = ""
	check("pages", h.runIDs(src, paged), 0, rowsOf(13, 14, 15), 15, "kind=a&page=1&since=12", "kind=a&page=2&since=12")

	h.defaulted = []string{"raw.t"}
	got := h.runIDs(src, "")
	check("defaulted mode", got, 1, nil, 15)
	if !strings.Contains(got.out, "write: {mode: append}") {
		t.Errorf("message: %s", got.out)
	}
}

// A run that a limit cuts advances the cursor only as far as every record it
// fetched was written, and never into records of one value.
func TestCursorLimits(t *testing.T) {
	const unsorted, raise = "not in ascending order", "raise the limit"
	for _, tc := range []struct {
		name   string
		ids    []int
		limit  string
		want   []int  // written, else
		err    string // the failure
		cursor int
		pages  int // requested
	}{
		{"max_records", []int{1, 2, 3}, `"max_records":2`, []int{1, 2}, "", 2, 2},
		{"tie across pages", []int{1, 2, 2, 3}, `"max_records":2`, []int{1}, "", 1, 2},
		{"tie within a page", []int{1, 2, 3, 3}, `"max_records":3`, []int{1, 2}, "", 2, 2},
		{"tie complete", []int{1, 2, 2, 3}, `"max_records":3`, []int{1, 2, 2}, "", 2, 2},
		{"all one value", []int{2, 2, 2, 3}, `"max_records":2`, nil, raise, 0, 2},
		{"first unwritten is smaller", []int{1, 3, 2}, `"max_records":2`, nil, unsorted, 0, 2},
		{"later unwritten is smaller", []int{1, 2, 3, 1}, `"max_records":2`, nil, unsorted, 0, 2},
		{"unwritten in the page", []int{3, 2}, `"max_records":1`, nil, unsorted, 0, 1},
		{"limit not reached", []int{3, 1, 2}, `"max_records":4`, []int{3, 1, 2}, "", 3, 2},
		{"limit is the end", []int{3, 1, 2}, `"max_records":3`, []int{3, 1, 2}, "", 3, 2},
		{"limit is the end, full page", []int{3, 1}, `"max_records":2`, []int{3, 1}, "", 3, 2},
		{"max_pages", []int{4, 5, 6}, `"max_pages":1`, []int{4, 5}, "", 5, 2},
		{"max_pages, tie", []int{4, 5, 5}, `"max_pages":1`, []int{4}, "", 4, 2},
		{"max_pages, one value", []int{5, 5, 5}, `"max_pages":1`, nil, raise, 0, 2},
		{"max_pages, descending", []int{6, 5, 4}, `"max_pages":1`, nil, unsorted, 0, 2},
		{"max_pages, smaller later", []int{1, 3, 2}, `"max_pages":1`, nil, unsorted, 0, 2},
		{"max_pages is the end", []int{2, 2}, `"max_pages":1`, []int{2, 2}, "", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &source{ids: tc.ids}
			h := newCursorHarness(t, src)
			got := h.runIDs(src, `,"pagination":{"type":"page","param":"page","page_size":2,`+tc.limit+`}`)
			if (got.exit == 1) != (tc.err != "") || got.exit > 1 || !strings.Contains(got.out, tc.err) || got.cursor != storedID(tc.cursor) ||
				!slices.Equal(h.table, rowsOf(tc.want...)) || len(got.queries) != tc.pages {
				t.Errorf("exit %d, table %s, cursor %s, queries %q\n%s", got.exit, h.table, got.cursor, got.queries, got.out)
			}
		})
	}

	// Runs in a row write every record once, whatever the limit cuts.
	src := &source{ids: []int{1, 2, 2, 3, 3, 4}}
	h := newCursorHarness(t, src)
	for range 4 {
		if got := h.runIDs(src, `,"pagination":{"type":"page","param":"page","page_size":2,"max_records":3}`); got.exit != 0 {
			t.Fatal(got.out)
		}
	}
	if !slices.Equal(h.table, rowsOf(src.ids...)) || string(h.stored["cursor"]) != storedID(4) {
		t.Errorf("table %s, cursor %s", h.table, h.stored["cursor"])
	}
}

// A full refresh fetches everything again. Its rows take the place of the old
// ones, and the cursor goes on from them.
func TestCursorFullRefresh(t *testing.T) {
	src := &source{ids: []int{1, 2, 3, 4, 5}}
	h := newCursorHarness(t, src)
	step := func(name, query string, cursor int, table ...int) {
		t.Helper()
		got := h.runIDs(src, "")
		if got.exit != 0 || !slices.Equal(got.queries, []string{query}) || got.cursor != storedID(cursor) || !slices.Equal(h.table, rowsOf(table...)) {
			t.Errorf("%s: exit %d, queries %q, cursor %s, table %s\n%s", name, got.exit, got.queries, got.cursor, h.table, got.out)
		}
	}
	step("first", "kind=a", 5, 1, 2, 3, 4, 5)
	src.ids = []int{2, 3, 4, 5, 6} // 1 is gone
	h.fullRefresh = true
	step("full refresh", "kind=a", 6, 2, 3, 4, 5, 6)
	h.fullRefresh = false
	src.ids = append(src.ids, 7)
	step("next", "kind=a&since=6", 7, 2, 3, 4, 5, 6, 7)
}

// Neither the cursor nor what is in its field gets into a log or a message.
func TestCursorValueNotShown(t *testing.T) {
	const secret, sent = "tok-5ecret", "2026-01-02T03:04:05.678Z"
	respond := func(body string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) })
	}
	hangUp := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
	badRedirect := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://[bad?"+r.URL.RawQuery)
		w.WriteHeader(http.StatusFound)
	})
	const newer = `[{"at":"2026-02-02T03:04:05.678Z"}]`
	for _, paged := range []string{"", `,"pagination":{"type":"page","param":"page","page_size":2,"max_pages":1}`} {
		for name, tc := range map[string]struct {
			api     http.Handler
			initial string
			extra   string
			columns []*pb.ColumnConfig
			exit    int
			want    string
		}{
			"success":       {respond(newer), sent, "", nil, 0, "since is sent (a timestamp of 24 characters)"},
			"request fails": {hangUp, sent, "", nil, 1, "since[]=REDACTED"},
			"bad redirect":  {badRedirect, sent, "", nil, 1, "since[]=REDACTED"},
			"token":         {respond(`[{"at":"` + secret + `"}]`), sent, "", nil, 1, `cursor field "at": a value is neither a number nor an RFC 3339 timestamp`},
			"object":        {respond(`[{"at":{"x":"` + secret + `"}}]`), sent, "", nil, 1, `cursor field "at": a record has an object`},
			"other kind":    {respond(`[{"at":5550123}]`), sent, "", nil, 1, "mix of numbers and timestamps"},
			"bad initial":   {respond(newer), secret, "", nil, 1, "cursor.initial: a value is neither"},
			"column type":   {respond(newer), sent, "", []*pb.ColumnConfig{{Name: "at", Type: "long"}}, 1, "not shown"},
			"renamed":       {respond(newer), sent, `,"fields":[{"path":"at","name":"x"}]`, []*pb.ColumnConfig{{Name: "x", Type: "long"}}, 1, "not shown"},
		} {
			t.Run(name+paged, func(t *testing.T) {
				h := newCursorHarness(t, tc.api)
				h.columns = tc.columns
				exit, out := h.run(fmt.Sprintf(`{"url":%q,"table_name":"t","cursor":{"field":"at","param":"since[]","initial":%q}%s%s}`, h.api, tc.initial, tc.extra, paged))
				if exit != tc.exit || !strings.Contains(strings.ReplaceAll(out, "since[] is", "since is"), tc.want) {
					t.Errorf("exit %d, want %d with %q\n%s", exit, tc.exit, tc.want, out)
				}
				for _, value := range []string{secret, "03:04:05", "03%3A04", "5550123"} {
					if strings.Contains(out, value) {
						t.Errorf("shows %q:\n%s", value, out)
					}
				}
			})
		}
	}

	// The stored value is private too, also one that cannot be read.
	for _, stored := range []string{`{"field":"at","value":"` + secret + `"}`, `"` + secret + `"`} {
		h := newCursorHarness(t, respond(newer))
		h.stored = map[string]json.RawMessage{"cursor": json.RawMessage(stored)}
		exit, out := h.run(fmt.Sprintf(`{"url":%q,"table_name":"t","cursor":{"field":"at","param":"since"}}`, h.api))
		if exit != 1 || !strings.Contains(out, "stored") || strings.Contains(out, secret) {
			t.Errorf("stored %s: exit %d\n%s", stored, exit, out)
		}
	}
}
