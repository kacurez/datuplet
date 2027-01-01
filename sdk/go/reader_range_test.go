package sdk

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

type rangeGateway struct{ configOnlyGateway }

func (rangeGateway) OpenReader(_ context.Context, req *pb.OpenReaderRequest) (*pb.OpenReaderResponse, error) {
	resp := &pb.OpenReaderResponse{ReaderId: "r-1", Table: req.Table, HttpEndpoint: "http://127.0.0.1:1/data/read/r-1"}
	switch req.Table {
	case "increment":
		resp.Range = &pb.SnapshotRange{FromSnapshotId: 3, ToSnapshotId: 5}
	case "refresh":
		resp.Range, resp.FullRefresh = &pb.SnapshotRange{ToSnapshotId: 5}, true
	}
	return resp, nil
}

func TestReaderRange(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterDataGatewayServer(srv, rangeGateway{})
	defer srv.Stop()
	go srv.Serve(lis) //nolint:errcheck
	t.Setenv("DATUPLET_GATEWAY_ADDR", lis.Addr().String())
	c, err := New(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, tc := range []struct {
		table       string
		from, to    int64
		ok, refresh bool
	}{{"all", 0, 0, false, false}, {"increment", 3, 5, true, false}, {"refresh", 0, 5, true, true}} {
		r, err := c.OpenReader(context.Background(), "", tc.table)
		if err != nil {
			t.Fatal(err)
		}
		if from, to, ok := r.Range(); from != tc.from || to != tc.to || ok != tc.ok || r.Refresh() != tc.refresh {
			t.Errorf("%s: Range = %d, %d, %v, Refresh = %v", tc.table, from, to, ok, r.Refresh())
		}
	}
}
