//go:build duckdb_arrow

package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	sdk "github.com/datuplet/datuplet/sdk/go"
)

// aliasGateway serves one Parquet file per input table and keeps what is
// written, resolving names with the gateway's own rules.
type aliasGateway struct {
	pb.UnimplementedDataGatewayServer
	config  *pb.ComponentConfig
	inputs  []iospec.Input
	outputs []iospec.Output
	files   map[string][]byte // <bucket>.<table> -> Parquet
	httpURL string

	mu      sync.Mutex
	written map[string][]byte // <bucket>.<table> -> Parquet
	reads   []string          // <bucket>/<table> of each OpenReader request
	refuse  int               // when set, the HTTP status of every chunk
}

func (g *aliasGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	return g.config, nil
}

func (g *aliasGateway) OpenReader(_ context.Context, req *pb.OpenReaderRequest) (*pb.OpenReaderResponse, error) {
	g.mu.Lock()
	g.reads = append(g.reads, req.Bucket+"/"+req.Table)
	g.mu.Unlock()
	_, bucket, table, err := iospec.ResolveInput(g.inputs, req.Bucket, req.Table)
	if err != nil {
		return nil, err
	}
	id := bucket + "." + table
	return &pb.OpenReaderResponse{ReaderId: id, HttpEndpoint: g.httpURL + "/read/" + id, Bucket: bucket, Table: table}, nil
}

func (g *aliasGateway) CloseReader(context.Context, *pb.CloseReaderRequest) (*pb.CloseReaderResponse, error) {
	return &pb.CloseReaderResponse{}, nil
}

func (g *aliasGateway) OpenWriter(_ context.Context, req *pb.OpenWriterRequest) (*pb.OpenWriterResponse, error) {
	_, bucket, table, err := iospec.ResolveOutput(g.outputs, req.Bucket, req.Table)
	if err != nil {
		return nil, err
	}
	id := bucket + "." + table
	return &pb.OpenWriterResponse{WriterId: id, HttpEndpoint: g.httpURL + "/write/" + id, Bucket: bucket, Table: table}, nil
}

func (g *aliasGateway) CloseWriter(context.Context, *pb.CloseWriterRequest) (*pb.CloseWriterResponse, error) {
	return &pb.CloseWriterResponse{}, nil
}

func (g *aliasGateway) Commit(context.Context, *pb.CommitRequest) (*pb.CommitResponse, error) {
	return &pb.CommitResponse{Success: true}, nil
}

func (g *aliasGateway) Log(context.Context, *pb.LogRequest) (*pb.LogResponse, error) {
	return &pb.LogResponse{}, nil
}

func (g *aliasGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if id, ok := strings.CutPrefix(r.URL.Path, "/read/"); ok {
		w.Header().Set("X-Datuplet-Is-Last", "true")
		w.Write(g.files[id]) //nolint:errcheck
		return
	}
	if g.refuse != 0 {
		http.Error(w, `{"error":"refused","code":"INVALID_ARGUMENT"}`, g.refuse)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	g.mu.Lock()
	g.written[strings.TrimPrefix(r.URL.Path, "/write/")] = body
	g.mu.Unlock()
	fmt.Fprint(w, `{"rows_accepted": 1}`)
}

// Two inputs share a table name and one table is listed twice: only the alias
// tells the entries apart, so inputs are opened by it. The SQL sees each under
// its alias, and the output alias names the table to write.
func TestRunNamesTablesByAlias(t *testing.T) {
	ctx := context.Background()
	conn := openTestConn(t)
	dir := t.TempDir()
	parquetOf := func(value string) []byte {
		path := filepath.Join(dir, value+".parquet")
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("COPY (SELECT '%s' AS region) TO '%s' (FORMAT PARQUET)", value, path)); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}

	g := &aliasGateway{
		config: &pb.ComponentConfig{
			Config: []byte(`{"sql": "CREATE TABLE both_regions AS SELECT e.region AS e, a.region AS a, u.region AS u FROM eu_orders e, eu_again a, us_orders u"}`),
			InputTables: []*pb.InputTableConfig{
				{Bucket: "crm-eu", Table: "orders", Alias: "eu_orders"},
				{Bucket: "crm-eu", Table: "orders", Alias: "eu_again"},
				{Bucket: "crm-us", Table: "orders", Alias: "us_orders"},
			},
			OutputConfig: &pb.OutputConfig{Tables: []*pb.TableOutputConfig{{Bucket: "mart", Name: "orders", Alias: "both_regions"}}},
		},
		inputs:  []iospec.Input{{Table: "crm-eu.orders", Alias: "eu_orders"}, {Table: "crm-eu.orders", Alias: "eu_again"}, {Table: "crm-us.orders", Alias: "us_orders"}},
		outputs: []iospec.Output{{Table: "mart.orders", Alias: "both_regions"}},
		files:   map[string][]byte{"crm-eu.orders": parquetOf("eu"), "crm-us.orders": parquetOf("us")},
		written: map[string][]byte{},
	}
	hs := httptest.NewServer(g)
	defer hs.Close()
	g.httpURL = hs.URL
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	pb.RegisterDataGatewayServer(gs, g)
	go gs.Serve(lis) //nolint:errcheck
	defer gs.Stop()
	t.Setenv("DATUPLET_GATEWAY_ADDR", lis.Addr().String())

	if err := run(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{"/eu_orders", "/eu_again", "/us_orders"}; !slices.Equal(g.reads, want) {
		t.Errorf("OpenReader requests (bucket/table) = %q, want %q: no bucket, the alias as table", g.reads, want)
	}
	out := g.written["mart.orders"]
	if len(g.written) != 1 || out == nil {
		t.Fatalf("written tables = %d, want only mart.orders", len(g.written))
	}
	path := filepath.Join(dir, "out.parquet")
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
	var e, a, u sql.NullString
	if err := conn.QueryRowContext(ctx, fmt.Sprintf("SELECT e, a, u FROM read_parquet('%s')", path)).Scan(&e, &a, &u); err != nil {
		t.Fatal(err)
	}
	if e.String != "eu" || a.String != "eu" || u.String != "us" {
		t.Errorf("row = (%s, %s, %s), want (eu, eu, us)", e.String, a.String, u.String)
	}

	// main exits with code 1 for a chunk the gateway refuses with HTTP 400.
	for code, want := range map[int]bool{http.StatusBadRequest: true, http.StatusInternalServerError: false} {
		g.refuse = code
		if err := run(ctx); err == nil || sdk.IsUserError(err) != want {
			t.Errorf("run with HTTP %d for the chunk = %v, want user error = %v", code, err, want)
		}
	}
}
