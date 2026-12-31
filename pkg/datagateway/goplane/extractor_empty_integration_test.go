//go:build integration

package goplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// TestIntegrationHTTPJSONExtractorEmptyResponse runs the real
// http-json-extractor binary, which commits by itself, against a real
// ServerV2: an empty response empties a replace table and leaves an append
// table alone.
func TestIntegrationHTTPJSONExtractorEmptyResponse(t *testing.T) {
	fx := sharedFixture(t)
	const ns = "gw_extractor_empty"
	ctx := context.Background()

	var body string // of the first page; every later one is empty
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if o := r.URL.Query().Get("offset"); o != "" && o != "0" {
			fmt.Fprint(w, "[]")
			return
		}
		fmt.Fprint(w, body)
	}))
	defer api.Close()

	scratch := t.TempDir()
	bin := filepath.Join(scratch, "http-json-extractor")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Dir = "../../../components/http-json-extractor"
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build http-json-extractor: %v\n%s", err, out)
	}

	runs := 0
	extract := func(t *testing.T, tbl, mode, response string, cols []iospec.Column, pagination map[string]any) {
		t.Helper()
		body = response
		runs++
		runID := fmt.Sprintf("%08d-extractor-empty", runs)
		iss := newRunTokenIssuer(t)
		tokenPath := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(tokenPath, []byte(iss.mint(t, runID, fx.projectID, fx.warehouseName)), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("RUN_ID", runID)
		conf := map[string]any{"url": api.URL, "table_name": tbl}
		if pagination != nil {
			conf["pagination"] = pagination
		}
		compCfg, _ := json.Marshal(conf)
		httpAddr := fmt.Sprintf("127.0.0.1:%d", freePort(t))
		grpcAddr := fmt.Sprintf("127.0.0.1:%d", freePort(t))
		srv, err := datagateway.NewServerV2(&datagateway.Config{
			RunID:              runID,
			ComponentName:      "http-json-extractor",
			ComponentCfg:       compCfg,
			Outputs:            []iospec.Output{{Table: ns + "." + tbl, Write: &iospec.Write{Mode: mode}, Columns: cols}},
			LakekeeperURL:      fx.catalogURL(),
			PipelineAPIJWKSURL: iss.jwks.URL,
			RunTokenPath:       tokenPath,
			HTTPAddr:           httpAddr,
		}, Factory)
		if err != nil {
			t.Fatalf("NewServerV2: %v", err)
		}
		served := make(chan error, 1)
		go func() { served <- srv.ServeWithHTTP(grpcAddr) }()
		defer func() {
			srv.Close()
			<-served
		}()
		waitHTTP(ctx, t, "http://"+httpAddr+"/health")

		runCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(runCtx, bin)
		cmd.Env = append(os.Environ(), "DATUPLET_GATEWAY_ADDR="+grpcAddr)
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Run(); err != nil {
			t.Fatalf("http-json-extractor: %v\n%s", err, out.String())
		}
	}
	rows := func(t *testing.T, tbl string) int64 {
		t.Helper()
		at, err := loadLK(t, resolver(t, fx), ns, tbl).Scan().ToArrowTable(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer at.Release()
		return at.NumRows()
	}
	columns := func(t *testing.T, tbl string) []string {
		t.Helper()
		var out []string
		for _, f := range loadLK(t, resolver(t, fx), ns, tbl).Schema().Fields() {
			out = append(out, f.Name+" "+f.Type.String())
		}
		return out
	}
	const twoRows = `[{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]`
	declared := []iospec.Column{
		{Name: "id", Type: "long"}, {Name: "n", Type: "int"}, {Name: "x", Type: "double"},
		{Name: "ok", Type: "boolean"}, {Name: "name", Type: "string"}, {Name: "d", Type: "date"},
		{Name: "at", Type: "timestamp"}, {Name: "atz", Type: "timestamptz"}, {Name: "v", Type: "variant"},
	}

	t.Run("declared columns", func(t *testing.T) {
		extract(t, "declared", "replace", "[]", declared, nil)
		want := []string{"id long", "n int", "x double", "ok boolean", "name string", "d date", "at timestamp", "atz timestamptz", "v variant"}
		if got := columns(t, "declared"); !reflect.DeepEqual(got, want) {
			t.Fatalf("created columns %q, want %q", got, want)
		}
		extract(t, "declared", "replace", twoRows, declared, nil)
		if n := rows(t, "declared"); n != 2 {
			t.Fatalf("%d rows, want 2", n)
		}
		extract(t, "declared", "replace", "[]", declared, nil)
		if n := rows(t, "declared"); n != 0 {
			t.Fatalf("%d rows after an empty response, want 0", n)
		}
	})
	t.Run("no columns, existing table", func(t *testing.T) {
		extract(t, "inferred", "replace", twoRows, nil, nil)
		before := columns(t, "inferred")
		extract(t, "inferred", "replace", "[]", nil, nil)
		if n := rows(t, "inferred"); n != 0 {
			t.Fatalf("%d rows after an empty response, want 0", n)
		}
		if got := columns(t, "inferred"); !reflect.DeepEqual(got, before) {
			t.Fatalf("columns %q, want %q kept", got, before)
		}
	})
	t.Run("no columns, missing table", func(t *testing.T) {
		var logged bytes.Buffer
		log.SetOutput(&logged)
		defer log.SetOutput(os.Stderr)
		extract(t, "missing", "replace", "[]", nil, nil)
		if !strings.Contains(logged.String(), ns+".missing closed without rows and without a schema") {
			t.Errorf("no log line about the missing table:\n%s", logged.String())
		}
		cat, err := resolver(t, fx).Catalog(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cat.LoadTable(ctx, catalog.ToIdentifier(ns, "missing")); !errors.Is(err, catalog.ErrNoSuchTable) {
			t.Fatalf("LoadTable = %v, want no such table", err)
		}
	})
	t.Run("append", func(t *testing.T) {
		extract(t, "log", "append", twoRows, nil, nil)
		extract(t, "log", "append", "[]", nil, nil)
		if n := rows(t, "log"); n != 2 {
			t.Fatalf("%d rows after an empty response, want 2", n)
		}
	})
	t.Run("paginated", func(t *testing.T) {
		pagination := map[string]any{"type": "offset", "param": "offset", "page_size": 2}
		extract(t, "paged", "replace", twoRows, nil, pagination)
		if n := rows(t, "paged"); n != 2 {
			t.Fatalf("%d rows, want 2", n)
		}
		extract(t, "paged", "replace", "[]", nil, pagination)
		if n := rows(t, "paged"); n != 0 {
			t.Fatalf("%d rows after an empty first page, want 0", n)
		}
	})
}
