package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// refusingGateway answers every chunk with status and code.
type refusingGateway struct {
	pb.UnimplementedDataGatewayServer
	config, chunkURL string
}

func (g *refusingGateway) GetConfig(context.Context, *pb.GetConfigRequest) (*pb.ComponentConfig, error) {
	return &pb.ComponentConfig{Config: []byte(g.config), OutputConfig: &pb.OutputConfig{Tables: []*pb.TableOutputConfig{{Bucket: "raw", Name: "t"}}}}, nil
}

func (g *refusingGateway) OpenWriter(context.Context, *pb.OpenWriterRequest) (*pb.OpenWriterResponse, error) {
	return &pb.OpenWriterResponse{WriterId: "w1", HttpEndpoint: g.chunkURL, Bucket: "raw", Table: "t"}, nil
}

func (g *refusingGateway) Log(context.Context, *pb.LogRequest) (*pb.LogResponse, error) {
	return &pb.LogResponse{}, nil
}

// A chunk the gateway refuses with HTTP 400 ends the component with exit code
// 1 (FailedUser), any other failure with an application error.
func TestRefusedChunkExitCode(t *testing.T) {
	if os.Getenv("DATUPLET_TEST_MAIN") != "" {
		main()
		return
	}
	for _, tc := range []struct {
		status int
		code   string
		user   bool
	}{{http.StatusBadRequest, "INVALID_ARGUMENT", true}, {http.StatusInternalServerError, "PROCESS_ERROR", false}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				fmt.Fprint(w, `[{"id": 1}]`)
				return
			}
			w.WriteHeader(tc.status)
			fmt.Fprintf(w, `{"error":"refused","code":%q}`, tc.code)
		}))
		defer srv.Close()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gs := grpc.NewServer()
		pb.RegisterDataGatewayServer(gs, &refusingGateway{config: `{"tables":[{"name":"t","literal":{"columns":["id"],"rows":[[1]]}}]}`, chunkURL: srv.URL})
		go gs.Serve(lis) //nolint:errcheck
		defer gs.Stop()

		cmd := exec.Command(os.Args[0], "-test.run=^TestRefusedChunkExitCode$")
		cmd.Env = append(os.Environ(), "DATUPLET_TEST_MAIN=1", "DATUPLET_GATEWAY_ADDR="+lis.Addr().String())
		out, _ := cmd.CombinedOutput()
		if got := cmd.ProcessState.ExitCode(); (got == 1) != tc.user || !tc.user && got < 20 {
			t.Errorf("HTTP %d: exit code %d, want user error = %v\n%s", tc.status, got, tc.user, out)
		}
	}
}
