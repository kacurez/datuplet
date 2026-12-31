//go:build duckdb_arrow

package main

import (
	"context"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/grpc"

	"github.com/datuplet/datuplet/pkg/datagateway/format"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// DuckDB's DATE, TIMESTAMP and TIMESTAMPTZ reach the gateway as types it
// creates the Iceberg columns date, timestamp and timestamptz from.
func TestRunKeepsTemporalTypes(t *testing.T) {
	ctx := context.Background()
	seed := filepath.Join(t.TempDir(), "seed.parquet")
	if _, err := openTestConn(t).ExecContext(ctx, "COPY (SELECT 1 AS n) TO '"+seed+"' (FORMAT PARQUET)"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(seed)
	if err != nil {
		t.Fatal(err)
	}
	g := &aliasGateway{
		config: &pb.ComponentConfig{
			Config:       []byte(`{"sql": "CREATE TABLE t AS SELECT DATE '2026-01-02' AS d, TIMESTAMP '2026-01-02 12:00:00' AS ts, TIMESTAMPTZ '2026-01-02 12:00:00+00' AS tz FROM seed"}`),
			InputTables:  []*pb.InputTableConfig{{Bucket: "raw", Table: "seed"}},
			OutputConfig: &pb.OutputConfig{Tables: []*pb.TableOutputConfig{{Bucket: "mart", Name: "t"}}},
		},
		inputs:  []iospec.Input{{Table: "raw.seed"}},
		files:   map[string][]byte{"raw.seed": data},
		outputs: []iospec.Output{{Table: "mart.t"}},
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
	rec, sch, err := format.NewParquetAdapter(nil, nil).Parse(g.written["mart.t"], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	want := []schema.DataType{schema.TypeDate, schema.TypeTimestamp, schema.TypeTimestampTz}
	if sch.NumColumns() != len(want) {
		t.Fatalf("columns = %d, want %d", sch.NumColumns(), len(want))
	}
	for i, w := range want {
		if c := sch.Column(i); c.Type != w {
			t.Errorf("column %s: gateway type %s, want %s", c.Name, c.Type, w)
		}
	}
}
