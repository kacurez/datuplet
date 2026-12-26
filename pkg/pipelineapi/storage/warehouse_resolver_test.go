package storage

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

func TestLakekeeperWarehouseResolver_DecodesNameAndID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"warehouses":[{"name":"wh","id":"uuid-1","warehouse-id":"uuid-1"}]}`))
	}))
	defer srv.Close()
	resolve := NewLakekeeperWarehouseResolver(WarehouseResolverConfig{
		LakekeeperURL: srv.URL + "/catalog",
		Minter:        func(context.Context) (tokens.ImpersonationToken, error) { return "tok", nil },
	})
	got, err := resolve(context.Background(), "lk")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if want := (lakekeeper.Warehouse{Name: "wh", ID: "uuid-1"}); got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestLakekeeperWarehouseResolver_RejectsMissingID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"warehouses":[{"name":"wh"}]}`))
	}))
	defer srv.Close()
	resolve := NewLakekeeperWarehouseResolver(WarehouseResolverConfig{
		LakekeeperURL: srv.URL + "/catalog",
		Minter:        func(context.Context) (tokens.ImpersonationToken, error) { return "tok", nil },
	})
	got, err := resolve(context.Background(), "lk")
	if err == nil || !strings.Contains(err.Error(), "has no id") {
		t.Fatalf("resolve = %+v, %v; want a missing-id error", got, err)
	}
}
