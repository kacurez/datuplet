//go:build duckdb_arrow

package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// bootErrorGateway answers a component's first call with err.
type bootErrorGateway struct {
	pb.UnimplementedDataGatewayServer
	err error
}

func (g *bootErrorGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	return nil, g.err
}

// How the component ends when its gateway has nothing for it to do, or did not
// start.
func TestStartErrorExitCode(t *testing.T) {
	if os.Getenv("DATUPLET_TEST_MAIN") != "" {
		main()
		return
	}
	for code, want := range map[codes.Code]int{codes.AlreadyExists: 0, codes.FailedPrecondition: 1, codes.Unavailable: 20} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gs := grpc.NewServer()
		pb.RegisterDataGatewayServer(gs, &bootErrorGateway{err: status.Error(code, "the reason")})
		go gs.Serve(lis) //nolint:errcheck
		defer gs.Stop()
		cmd := exec.Command(os.Args[0], "-test.run=^TestStartErrorExitCode$")
		cmd.Env = append(os.Environ(), "DATUPLET_TEST_MAIN=1", "DATUPLET_GATEWAY_ADDR="+lis.Addr().String())
		out, _ := cmd.CombinedOutput()
		if got := cmd.ProcessState.ExitCode(); got != want || !strings.Contains(string(out), "DUPLET_STATUS_MESSAGE:") || !strings.Contains(string(out), "the reason") {
			t.Errorf("%v: exit code %d, want %d\n%s", code, got, want, out)
		}
	}
}
