//go:build duckdb_arrow

package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"google.golang.org/grpc"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// incrementGateway serves one input in read.mode new that has no rows, as one
// Parquet file without rows or as no file at all, and keeps what is written.
type incrementGateway struct {
	pb.UnimplementedDataGatewayServer
	httpURL   string
	emptyBody bool

	mu      sync.Mutex
	written map[string][]byte // by table
	acks    []int64           // rows of each acknowledged read
	cut     bool              // the last chunk breaks off
}

func (g *incrementGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	cfg, err := json.Marshal(map[string]string{"sql": `
		CREATE TABLE copied AS SELECT id, ts, note FROM ev;
		CREATE TABLE seen AS SELECT getvariable('datuplet_refresh') AS refresh,
			getvariable('datuplet_from_snapshot_ev') AS from_snapshot,
			getvariable('datuplet_to_snapshot_ev') AS to_snapshot,
			(SELECT count(*) FROM ev) AS n;`})
	return &pb.ComponentConfig{
		Config:       cfg,
		InputTables:  []*pb.InputTableConfig{{Bucket: "raw", Table: "events", Alias: "ev"}},
		OutputConfig: &pb.OutputConfig{Tables: []*pb.TableOutputConfig{{Bucket: "mart", Name: "copied"}, {Bucket: "mart", Name: "seen"}}},
	}, err
}

func (g *incrementGateway) OpenReader(context.Context, *pb.OpenReaderRequest) (*pb.OpenReaderResponse, error) {
	return &pb.OpenReaderResponse{
		ReaderId: "r-1", HttpEndpoint: g.httpURL + "/data/read/r-1", Bucket: "raw", Table: "events",
		Schema: &pb.Schema{Columns: []*pb.ColumnDef{
			{Name: "id", Type: "int64"}, {Name: "ts", Type: "timestamptz"}, {Name: "note", Type: "string"},
		}},
		Range:       &pb.SnapshotRange{FromSnapshotId: 7301234567890123456, ToSnapshotId: 7301234567890123457},
		FullRefresh: true,
	}, nil
}

func (g *incrementGateway) AckReader(_ context.Context, req *pb.AckReaderRequest) (*pb.AckReaderResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.acks = append(g.acks, req.Rows)
	return &pb.AckReaderResponse{}, nil
}

func (g *incrementGateway) CloseReader(context.Context, *pb.CloseReaderRequest) (*pb.CloseReaderResponse, error) {
	return &pb.CloseReaderResponse{}, nil
}

func (g *incrementGateway) OpenWriter(_ context.Context, req *pb.OpenWriterRequest) (*pb.OpenWriterResponse, error) {
	return &pb.OpenWriterResponse{WriterId: req.Table, HttpEndpoint: g.httpURL + "/data/write/" + req.Table}, nil
}

func (g *incrementGateway) CloseWriter(context.Context, *pb.CloseWriterRequest) (*pb.CloseWriterResponse, error) {
	return &pb.CloseWriterResponse{}, nil
}

func (g *incrementGateway) Commit(context.Context, *pb.CommitRequest) (*pb.CommitResponse, error) {
	return &pb.CommitResponse{Success: true}, nil
}

func (g *incrementGateway) Log(context.Context, *pb.LogRequest) (*pb.LogResponse, error) {
	return &pb.LogResponse{}, nil
}

func (g *incrementGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if table, ok := strings.CutPrefix(r.URL.Path, "/data/write/"); ok {
		data, _ := io.ReadAll(r.Body)
		g.mu.Lock()
		g.written[table] = data
		g.mu.Unlock()
		_, _ = io.WriteString(w, `{"rows_accepted":0}`)
		return
	}
	var body bytes.Buffer
	if !g.emptyBody {
		sch := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
			{Name: "note", Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil)
		pw, err := pqarrow.NewFileWriter(sch, &body, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
		if err == nil {
			err = pw.Close()
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("X-Datuplet-Is-Last", "true")
	if g.cut {
		w.Header().Set("Content-Length", strconv.Itoa(body.Len()+1))
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(body.Len()))
	}
	_, _ = w.Write(body.Bytes())
}

// An increment with nothing new is a relation with the input's columns and no
// rows, and the SQL can ask what the run reads.
func TestEmptyIncrement(t *testing.T) {
	for name, emptyBody := range map[string]bool{"zero-row file": false, "no file": true} {
		t.Run(name, func(t *testing.T) {
			g := &incrementGateway{emptyBody: emptyBody, written: map[string][]byte{}}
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

			g.cut = true
			if err := run(context.Background()); err == nil || len(g.acks) != 0 {
				t.Fatalf("a chunk that breaks off: %v, acknowledged %v", err, g.acks)
			}
			g.cut = false
			if err := run(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(g.acks) != 1 || g.acks[0] != 0 {
				t.Errorf("acknowledged %v, want once 0 rows", g.acks)
			}

			db, err := sql.Open("duckdb", "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			file := func(table string) string {
				path := filepath.Join(t.TempDir(), table+".parquet")
				if err := os.WriteFile(path, g.written[table], 0o600); err != nil {
					t.Fatal(err)
				}
				return "read_parquet('" + escapeSQL(path) + "')"
			}

			var columns string
			if err := db.QueryRow("SELECT string_agg(column_name || ' ' || column_type, ', ') FROM (DESCRIBE SELECT * FROM " + file("copied") + ")").Scan(&columns); err != nil {
				t.Fatal(err)
			}
			if want := "id BIGINT, ts TIMESTAMP WITH TIME ZONE, note VARCHAR"; columns != want {
				t.Errorf("columns = %q, want %q", columns, want)
			}
			var refresh bool
			var from, to, n int64
			if err := db.QueryRow("SELECT refresh, from_snapshot, to_snapshot, n FROM "+file("seen")).Scan(&refresh, &from, &to, &n); err != nil {
				t.Fatal(err)
			}
			if !refresh || from != 7301234567890123456 || to != 7301234567890123457 || n != 0 {
				t.Errorf("refresh=%v from=%d to=%d rows=%d", refresh, from, to, n)
			}
		})
	}
}
