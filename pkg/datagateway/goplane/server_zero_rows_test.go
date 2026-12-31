package goplane

import (
	"context"
	"os"
	"testing"

	"github.com/datuplet/datuplet/pkg/datagateway"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// The zero-row Parquet file DuckDB writes, which has no row group, goes
// through the gateway and this plane and leaves a writer without files.
func TestServerZeroRowParquet(t *testing.T) {
	data, err := os.ReadFile("../testdata/duckdb_zero_rows.parquet")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s, err := datagateway.NewServerV2(&datagateway.Config{
		RunID: "0123456789abcdef", LocalDataDir: t.TempDir(), Outputs: []iospec.Output{{Table: "raw.t"}},
	}, Factory)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	open, err := s.OpenWriter(ctx, &pb.OpenWriterRequest{Table: "t", InputFormat: pb.DataFormat_FORMAT_PARQUET})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteChunk(ctx, &pb.WriteChunkRequest{WriterId: open.WriterId, Data: data}); err != nil {
		t.Fatal(err)
	}
	closed, err := s.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: open.WriterId})
	if err != nil || closed.FilesWritten != 0 || closed.TotalRows != 0 {
		t.Fatalf("CloseWriter = %+v, %v; want no files", closed, err)
	}
	if resp, err := s.Commit(ctx, &pb.CommitRequest{}); err != nil || !resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
}
