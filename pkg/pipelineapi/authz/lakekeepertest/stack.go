//go:build integration

// Package lakekeepertest runs the Postgres, OpenFGA and Lakekeeper containers
// that integration tests share. All of them use host networking.
package lakekeepertest

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	OpenFGAImage    = "openfga/openfga:v1.22.1"
	LakekeeperImage = "quay.io/lakekeeper/catalog:v0.15.3"

	postgresImage = "postgres:16"

	StoreName    = "lakekeeper"
	ModelVersion = "4.15"
)

// Stack is an OpenFGA server and a Lakekeeper database after `lakekeeper migrate`.
type Stack struct {
	OpenFGAURL string
	// LakekeeperEnv is the environment `lakekeeper migrate` ran with.
	LakekeeperEnv map[string]string
}

// StartMigrated starts Postgres and OpenFGA and runs `lakekeeper migrate`,
// which writes the store, the model and its pin.
func StartMigrated(t *testing.T) Stack {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	ports := FreePorts(t, 3)
	pgPort, httpPort, grpcPort := ports[0], ports[1], ports[2]

	StartContainer(ctx, t, testcontainers.ContainerRequest{
		Image: postgresImage,
		Env:   map[string]string{"POSTGRES_PASSWORD": "authz-it", "POSTGRES_DB": "lakekeeper"},
		Cmd:   []string{"-c", fmt.Sprintf("port=%d", pgPort), "-c", "listen_addresses=127.0.0.1"},
		WaitingFor: wait.ForExec([]string{"pg_isready", "-h", "127.0.0.1", "-p", fmt.Sprint(pgPort)}).
			WithStartupTimeout(90 * time.Second),
	})

	fgaURL := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	StartContainer(ctx, t, testcontainers.ContainerRequest{
		Image: OpenFGAImage,
		Cmd: []string{"run",
			fmt.Sprintf("--http-addr=127.0.0.1:%d", httpPort),
			fmt.Sprintf("--grpc-addr=127.0.0.1:%d", grpcPort),
			"--playground-enabled=false",
			"--metrics-enabled=false",
		},
	})
	WaitHTTP(ctx, t, fgaURL+"/healthz")

	db := fmt.Sprintf("postgres://postgres:authz-it@127.0.0.1:%d/lakekeeper", pgPort)
	env := map[string]string{
		"LAKEKEEPER__PG_DATABASE_URL_READ":  db,
		"LAKEKEEPER__PG_DATABASE_URL_WRITE": db,
		"LAKEKEEPER__PG_ENCRYPTION_KEY":     "authz-it-throwaway-key",
		"LAKEKEEPER__AUTHZ_BACKEND":         "openfga",
		"LAKEKEEPER__OPENFGA__ENDPOINT":     fmt.Sprintf("http://127.0.0.1:%d", grpcPort),
		"LAKEKEEPER__OPENFGA__STORE_NAME":   StoreName,
	}
	migrate := StartContainer(ctx, t, testcontainers.ContainerRequest{
		Image:      LakekeeperImage,
		Env:        env,
		Cmd:        []string{"migrate"},
		WaitingFor: wait.ForExit().WithExitTimeout(3 * time.Minute),
	})
	state, err := migrate.State(ctx)
	if err != nil {
		t.Fatalf("lakekeeper migrate state: %v", err)
	}
	if state.ExitCode != 0 {
		var logs []byte
		if r, err := migrate.Logs(ctx); err == nil {
			logs, _ = io.ReadAll(r)
		}
		t.Fatalf("lakekeeper migrate exited %d:\n%s", state.ExitCode, logs)
	}
	return Stack{OpenFGAURL: fgaURL, LakekeeperEnv: env}
}

// StartContainer starts req on the host network and removes it with the test.
func StartContainer(ctx context.Context, t *testing.T, req testcontainers.ContainerRequest) testcontainers.Container {
	t.Helper()
	req.HostConfigModifier = func(hc *container.HostConfig) { hc.NetworkMode = "host" }
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("start %s container: %v", req.Image, err)
	}
	return c
}

// WaitHTTP waits until url answers 200.
func WaitHTTP(ctx context.Context, t *testing.T, url string) {
	t.Helper()
	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if resp, err := client.Do(req); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", url)
}

// FreePorts returns n distinct free loopback ports.
func FreePorts(t *testing.T, n int) []int {
	t.Helper()
	ports := make([]int, n)
	for i := range ports {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		ports[i] = l.Addr().(*net.TCPAddr).Port
	}
	return ports
}
