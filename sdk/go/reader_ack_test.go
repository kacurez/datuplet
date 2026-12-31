package sdk

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// ackGateway serves two chunks of 2 and 3 rows, over HTTP or gRPC, and accepts
// the acknowledgement of all 5.
type ackGateway struct {
	configOnlyGateway
	http   string // endpoint, "" for gRPC
	served atomic.Int32
	acks   atomic.Int32
}

func (g *ackGateway) OpenReader(_ context.Context, req *pb.OpenReaderRequest) (*pb.OpenReaderResponse, error) {
	resp := &pb.OpenReaderResponse{ReaderId: "r-1", Table: req.Table, HttpEndpoint: g.http}
	if req.Table == "increment" {
		resp.Range = &pb.SnapshotRange{ToSnapshotId: 5}
	}
	return resp, nil
}

func (g *ackGateway) ReadChunk(_ *pb.ReadChunkRequest, stream pb.DataGateway_ReadChunkServer) error {
	if err := stream.Send(&pb.DataChunk{Data: []byte("ab"), RowsInChunk: 2}); err != nil {
		return err
	}
	return stream.Send(&pb.DataChunk{Data: []byte("cde"), RowsInChunk: 3, IsLast: true})
}

func (g *ackGateway) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	last := g.served.Add(1) == 2
	w.Header().Set("X-Datuplet-Is-Last", strconv.FormatBool(last))
	w.Header().Set("X-Datuplet-Rows", map[bool]string{false: "2", true: "3"}[last])
	_, _ = io.WriteString(w, map[bool]string{false: "ab", true: "cde"}[last])
}

func (g *ackGateway) AckReader(_ context.Context, req *pb.AckReaderRequest) (*pb.AckReaderResponse, error) {
	if req.ReaderId != "r-1" || req.Rows != 5 {
		return nil, status.Errorf(codes.FailedPrecondition, "%d rows", req.Rows)
	}
	g.acks.Add(1)
	return &pb.AckReaderResponse{}, nil
}

func (g *ackGateway) CloseReader(context.Context, *pb.CloseReaderRequest) (*pb.CloseReaderResponse, error) {
	return &pb.CloseReaderResponse{}, nil
}

func (g *ackGateway) open(t *testing.T, transport, table string) *Reader {
	t.Helper()
	if transport == "http" {
		hs := httptest.NewServer(g)
		t.Cleanup(hs.Close)
		g.http = hs.URL
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterDataGatewayServer(srv, g)
	t.Cleanup(srv.Stop)
	go srv.Serve(lis) //nolint:errcheck
	t.Setenv("DATUPLET_GATEWAY_ADDR", lis.Addr().String())
	c, err := New(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	r, err := c.OpenReader(context.Background(), "", table)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// The reader acknowledges an input in read.mode new once the consumer asks for
// more after the last chunk, and not before.
func TestReaderAcknowledges(t *testing.T) {
	ctx := context.Background()
	for _, transport := range []string{"http", "grpc"} {
		for how, next := range map[string]func(*Reader) error{
			"NextChunk":   func(r *Reader) error { _, err := r.NextChunk(); return err },
			"NextChunkTo": func(r *Reader) error { _, err := r.NextChunkTo(ctx, io.Discard); return err },
		} {
			t.Run(transport+" "+how, func(t *testing.T) {
				g := &ackGateway{}
				r := g.open(t, transport, "increment")
				for i := range 2 {
					if err := next(r); err != nil || g.acks.Load() != 0 {
						t.Fatalf("chunk %d: %v, %d acks", i, err, g.acks.Load())
					}
				}
				if err := next(r); err != io.EOF || g.acks.Load() != 1 {
					t.Errorf("end: %v, %d acks", err, g.acks.Load())
				}
			})
		}
		t.Run(transport+" not to the end", func(t *testing.T) {
			g := &ackGateway{}
			r := g.open(t, transport, "increment")
			for range 2 { // the last chunk is there, but not known to be processed
				if _, err := r.NextChunk(); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Close(ctx); err != nil || g.acks.Load() != 0 {
				t.Errorf("Close: %v, %d acks", err, g.acks.Load())
			}
		})
		t.Run(transport+" lost chunk", func(t *testing.T) {
			g := &ackGateway{}
			r := g.open(t, transport, "increment")
			if _, err := r.NextChunkTo(ctx, failingWriter{}); !errors.Is(err, errDisk) {
				t.Fatalf("NextChunkTo = %v", err)
			}
			err := error(nil)
			for err == nil {
				_, err = r.NextChunk()
			}
			if err == io.EOF || !strings.Contains(err.Error(), "acknowledge") || g.acks.Load() != 0 {
				t.Errorf("end = %v, %d acks", err, g.acks.Load())
			}
		})
		t.Run(transport+" another mode", func(t *testing.T) {
			g := &ackGateway{}
			r := g.open(t, transport, "all")
			err := error(nil)
			for err == nil {
				_, err = r.NextChunk()
			}
			if err != io.EOF || g.acks.Load() != 0 {
				t.Errorf("end = %v, %d acks", err, g.acks.Load())
			}
		})
	}
}

var errDisk = errors.New("disk full")

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errDisk }
