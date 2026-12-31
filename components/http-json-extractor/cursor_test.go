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
	for _, s := range []string{"", "2026-01-01", "abc", "Inf", "0x10"} {
		if _, err := parseCursorValue(s); err == nil {
			t.Errorf("parseCursorValue(%q) succeeded", s)
		}
	}
}

// cursorGateway keeps the state the way the real one does: what SetState sets is
// stored by Commit, and a full refresh starts from none.
type cursorGateway struct {
	pb.UnimplementedDataGatewayServer
	mu               sync.Mutex
	config, chunkURL string
	defaulted        []string
	fullRefresh      bool
	stored, pending  map[string]json.RawMessage
	rows, commits    int64
}

func (g *cursorGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pending, g.rows = nil, 0 // a new attempt
	return &pb.ComponentConfig{Config: []byte(g.config), DefaultedModeOutputs: g.defaulted,
		OutputConfig: &pb.OutputConfig{Tables: []*pb.TableOutputConfig{{Bucket: "raw", Name: "t", WriteMode: "append"}}}}, nil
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
	if g.pending == nil {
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
	if g.pending != nil {
		g.stored = g.pending
	}
	g.commits++
	return &pb.CommitResponse{Success: true}, nil
}

func (g *cursorGateway) Log(context.Context, *pb.LogRequest) (*pb.LogResponse, error) {
	return &pb.LogResponse{}, nil
}

func (g *cursorGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rd, err := ipc.NewReader(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rd.Release()
	var rows int64
	for rd.Next() {
		rows += rd.Record().NumRows()
	}
	g.mu.Lock()
	g.rows += rows
	g.mu.Unlock()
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

type cursorRun struct {
	exit    int
	out     string
	rows    int64
	queries []string
	cursor  string
}

func TestCursorRuns(t *testing.T) {
	if os.Getenv("DATUPLET_TEST_MAIN") != "" {
		main()
		return
	}
	src := &source{}
	api := httptest.NewServer(src)
	defer api.Close()
	g := &cursorGateway{}
	chunks := httptest.NewServer(g)
	defer chunks.Close()
	g.chunkURL = chunks.URL
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterDataGatewayServer(gs, g)
	go gs.Serve(lis) //nolint:errcheck
	defer gs.Stop()

	run := func(extra string) cursorRun {
		t.Helper()
		g.config = fmt.Sprintf(`{"url":%q,"table_name":"t","cursor":{"field":"meta.id","param":"since"}%s}`, api.URL+"?kind=a", extra)
		src.queries = nil
		cmd := exec.Command(os.Args[0], "-test.run=^TestCursorRuns$")
		cmd.Env = append(os.Environ(), "DATUPLET_TEST_MAIN=1", "DATUPLET_GATEWAY_ADDR="+lis.Addr().String())
		out, _ := cmd.CombinedOutput()
		return cursorRun{cmd.ProcessState.ExitCode(), string(out), g.rows, slices.Clone(src.queries), string(g.stored["cursor"])}
	}
	check := func(name string, got cursorRun, exit int, rows int64, cursor string, queries ...string) {
		t.Helper()
		want := ""
		if cursor != "" {
			want = fmt.Sprintf(`{"field":"meta.id","value":"%s"}`, cursor)
		}
		if got.exit != exit || got.rows != rows || got.cursor != want || !slices.Equal(got.queries, queries) {
			t.Errorf("%s: exit %d, %d rows, cursor %s, queries %q; want %d, %d, %s, %q\n%s",
				name, got.exit, got.rows, got.cursor, got.queries, exit, rows, want, queries, got.out)
		}
	}

	src.ids = []int{3, 10, 9} // the largest is not the last
	check("first", run(""), 0, 3, "10", "kind=a")
	src.ids = append(src.ids, 12, 11)
	check("second", run(""), 0, 2, "12", "kind=a&since=10")
	check("nothing new", run(""), 0, 0, "12", "kind=a&since=12")

	paged := `,"pagination":{"type":"page","param":"page","page_size":2}`
	src.ids = append(src.ids, 13, 14, 15)
	src.fail = "2"
	got := run(paged)
	check("failed run", got, 1, got.rows, "12", "kind=a&page=1&since=12", "kind=a&page=2&since=12")
	src.fail = ""
	check("pages", run(paged), 0, 3, "15", "kind=a&page=1&since=12", "kind=a&page=2&since=12")

	g.fullRefresh = true
	src.ids = []int{1, 2}
	check("full refresh", run(""), 0, 2, "2", "kind=a")
	g.fullRefresh = false

	// A limit needs ascending records: else 4 would be passed over for good.
	src.ids = []int{6, 5, 4}
	limited := `,"pagination":{"type":"page","param":"page","page_size":2,"max_pages":1}`
	got = run(limited)
	check("limit, descending", got, 1, got.rows, "2", "kind=a&page=1&since=2")
	src.ids = []int{4, 5, 6}
	check("limit, ascending", run(limited), 0, 2, "5", "kind=a&page=1&since=2")

	g.defaulted = []string{"raw.t"}
	got = run("")
	check("defaulted mode", got, 1, 0, "5")
	if !strings.Contains(got.out, "write: {mode: append}") {
		t.Errorf("message: %s", got.out)
	}
}
