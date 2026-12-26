package storage

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
	"github.com/datuplet/datuplet/pkg/pipelineapi/projectgate"
	"github.com/datuplet/datuplet/pkg/pipelineapi/queryproxy"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

func TestPreview_ResolvesWarehouseOnce(t *testing.T) {
	var catalogWarehouse atomic.Value
	var resolves atomic.Int32
	runner := &fakePreviewRunner{res: &queryproxy.Result{}}
	h := &HTTPHandlers{
		Svc: &Service{
			LakekeeperURL: newFakeLakekeeper(t, &catalogWarehouse),
			Minter:        func(context.Context) (tokens.ImpersonationToken, error) { return "tok", nil },
		},
		Gate: &projectgate.Gate{
			LakekeeperProjectIDFor: func(context.Context, uuid.UUID) (string, error) { return fixtureLakekeeperProjectID, nil },
			Authorizer:             allowedFake(),
			WarehouseFor: func(context.Context, string) (lakekeeper.Warehouse, error) {
				n := resolves.Add(1)
				return lakekeeper.Warehouse{Name: fmt.Sprintf("wh-%d", n), ID: fmt.Sprintf("wh-%d-id", n)}, nil
			},
		},
		Query: runner,
	}
	srv := newPreviewTestServer(t, h, stubResolver{})

	resp, err := http.Get(srv.URL + "/api/v1/storage/projects/" + fixtureProjectID + "/tables/raw/events/preview")
	if err != nil {
		t.Fatalf("GET preview: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if n := resolves.Load(); n != 1 {
		t.Errorf("warehouse resolved %d times, want 1", n)
	}
	if got := catalogWarehouse.Load(); got != "wh-1" {
		t.Errorf("catalog opened on %v, want wh-1", got)
	}
	if want := fixtureLakekeeperProjectID + "/wh-1"; runner.got.warehouse != want {
		t.Errorf("runner got warehouse = %q, want %q", runner.got.warehouse, want)
	}
}
