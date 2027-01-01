package sdk

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

type configOnlyGateway struct {
	pb.UnimplementedDataGatewayServer
}

func (configOnlyGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	return &pb.ComponentConfig{}, nil
}

// The component container can start before its gateway sidecar listens;
// New must wait for the gateway instead of failing on connection refused.
func TestNew_WaitsForGatewayToListen(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close()
	t.Setenv("DATUPLET_GATEWAY_ADDR", addr)

	srv := grpc.NewServer()
	pb.RegisterDataGatewayServer(srv, configOnlyGateway{})
	defer srv.Stop()
	go func() {
		time.Sleep(500 * time.Millisecond)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Errorf("late listen: %v", err)
			return
		}
		_ = srv.Serve(l)
	}()

	c, err := New(context.Background())
	if err != nil {
		t.Fatalf("New before the gateway listens: %v", err)
	}
	c.Close()
}

type bootErrorGateway struct {
	pb.UnimplementedDataGatewayServer
	err error
}

func (g bootErrorGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	return nil, g.err
}

// New tells a component that the run already committed it, and keeps the status
// of any other boot error.
func TestNew_BootErrors(t *testing.T) {
	for code, want := range map[codes.Code]struct{ committed, user bool }{
		codes.AlreadyExists: {committed: true}, codes.FailedPrecondition: {user: true}, codes.Unavailable: {},
	} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer()
		pb.RegisterDataGatewayServer(srv, bootErrorGateway{err: status.Error(code, "the reason")})
		go srv.Serve(lis) //nolint:errcheck
		t.Setenv("DATUPLET_GATEWAY_ADDR", lis.Addr().String())
		_, err = New(context.Background())
		srv.Stop()
		if errors.Is(err, ErrAlreadyCommitted) != want.committed || IsUserError(err) != want.user || !strings.Contains(err.Error(), "the reason") {
			t.Errorf("%v: %v", code, err)
		}
	}
}
