//go:build integration

package authz

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	upstreamPostgresImage   = "postgres:16"
	upstreamLakekeeperImage = "quay.io/lakekeeper/catalog:v0.15.3"
	upstreamStoreName       = "lakekeeper"
	upstreamModelVersion    = "4.15"
)

type upstreamFGA struct {
	URL, StoreID, ModelID string
}

// startUpstreamFGA returns an OpenFGA server holding the store, model and pin
// that `lakekeeper migrate` writes. All containers use host networking.
func startUpstreamFGA(t *testing.T) upstreamFGA {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	ports := freePorts(t, 3)
	pgPort, httpPort, grpcPort := ports[0], ports[1], ports[2]

	startHostContainer(ctx, t, testcontainers.ContainerRequest{
		Image: upstreamPostgresImage,
		Env:   map[string]string{"POSTGRES_PASSWORD": "authz-it", "POSTGRES_DB": "lakekeeper"},
		Cmd:   []string{"-c", fmt.Sprintf("port=%d", pgPort), "-c", "listen_addresses=127.0.0.1"},
		WaitingFor: wait.ForExec([]string{"pg_isready", "-h", "127.0.0.1", "-p", fmt.Sprint(pgPort)}).
			WithStartupTimeout(90 * time.Second),
	})

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	startHostContainer(ctx, t, testcontainers.ContainerRequest{
		Image: openfgaImage,
		Cmd: []string{"run",
			fmt.Sprintf("--http-addr=127.0.0.1:%d", httpPort),
			fmt.Sprintf("--grpc-addr=127.0.0.1:%d", grpcPort),
			"--playground-enabled=false",
			"--metrics-enabled=false",
		},
	})
	waitHealthz(ctx, t, baseURL+"/healthz")

	db := fmt.Sprintf("postgres://postgres:authz-it@127.0.0.1:%d/lakekeeper", pgPort)
	migrate := startHostContainer(ctx, t, testcontainers.ContainerRequest{
		Image: upstreamLakekeeperImage,
		Env: map[string]string{
			"LAKEKEEPER__PG_DATABASE_URL_READ":  db,
			"LAKEKEEPER__PG_DATABASE_URL_WRITE": db,
			"LAKEKEEPER__PG_ENCRYPTION_KEY":     "authz-it-throwaway-key",
			"LAKEKEEPER__AUTHZ_BACKEND":         "openfga",
			"LAKEKEEPER__OPENFGA__ENDPOINT":     fmt.Sprintf("http://127.0.0.1:%d", grpcPort),
			"LAKEKEEPER__OPENFGA__STORE_NAME":   upstreamStoreName,
		},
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

	storeID, modelID, err := resolvePin(ctx, baseURL, "", upstreamStoreName, upstreamModelVersion)
	if err != nil {
		t.Fatalf("resolve upstream store and model: %v", err)
	}
	return upstreamFGA{URL: baseURL, StoreID: storeID, ModelID: modelID}
}

func startHostContainer(ctx context.Context, t *testing.T, req testcontainers.ContainerRequest) testcontainers.Container {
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

func waitHealthz(ctx context.Context, t *testing.T, url string) {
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

func freePorts(t *testing.T, n int) []int {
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

func TestUpstreamModelFixture(t *testing.T) {
	fga := startUpstreamFGA(t)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(fmt.Sprintf("%s/stores/%s/authorization-models/%s", fga.URL, fga.StoreID, fga.ModelID))
	if err != nil {
		t.Fatalf("get model: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get model: HTTP %d", resp.StatusCode)
	}
	var out struct {
		Model struct {
			Types []struct {
				Type      string                     `json:"type"`
				Relations map[string]json.RawMessage `json:"relations"`
			} `json:"type_definitions"`
		} `json:"authorization_model"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode model: %v", err)
	}
	relations := map[string]map[string]json.RawMessage{}
	for _, td := range out.Model.Types {
		relations[td.Type] = td.Relations
	}
	for typ, want := range map[string][]string{
		"project":   {"project_admin", "security_admin", "data_admin", "select", "describe_effective"},
		"warehouse": {"create", "write", "select", "modify"},
		"server":    {"admin"},
	} {
		for _, rel := range want {
			if _, ok := relations[typ][rel]; !ok {
				t.Errorf("model %s has no relation %s#%s", fga.ModelID, typ, rel)
			}
		}
	}
}

// The upstream model has none of the Datuplet roles the code still uses.
func TestResolveStoreAndModel_UpstreamModelLacksForkRoles(t *testing.T) {
	fga := startUpstreamFGA(t)
	_, _, err := ResolveStoreAndModel(context.Background(), fga.URL, "", upstreamStoreName, upstreamModelVersion)
	want := "lacks required relations: project#datuplet_member, project#editor, project#viewer"
	if err == nil || !strings.HasSuffix(err.Error(), want) {
		t.Fatalf("err = %v, want suffix %q", err, want)
	}
}
