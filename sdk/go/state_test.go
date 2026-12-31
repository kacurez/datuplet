package sdk

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

type stateGateway struct {
	configOnlyGateway
	key, value string
}

func (g *stateGateway) GetState(context.Context, *pb.GetStateRequest) (*pb.GetStateResponse, error) {
	return &pb.GetStateResponse{State: []byte(`{"cursor":12345678901234567890}`)}, nil
}

func (g *stateGateway) SetState(_ context.Context, req *pb.SetStateRequest) (*pb.SetStateResponse, error) {
	g.key, g.value = req.Key, string(req.Value)
	return &pb.SetStateResponse{}, nil
}

func TestState(t *testing.T) {
	g := &stateGateway{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterDataGatewayServer(srv, g)
	t.Cleanup(srv.Stop)
	go srv.Serve(lis) //nolint:errcheck
	t.Setenv("DATUPLET_GATEWAY_ADDR", lis.Addr().String())
	client, err := New(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	state, err := client.State(context.Background())
	if err != nil || string(state["cursor"]) != "12345678901234567890" {
		t.Errorf("State = %s, %v", state["cursor"], err)
	}
	if err := client.SetState(context.Background(), "cursor", "b"); err != nil || g.key != "cursor" || g.value != `"b"` {
		t.Errorf("SetState: %q = %q, %v", g.key, g.value, err)
	}
}
