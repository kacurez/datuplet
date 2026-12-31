package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

func TestInputs(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "users.csv")
	if err := os.WriteFile(file, []byte("id\n7\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(t.TempDir(), "none.csv")
	if err := os.WriteFile(empty, []byte("id\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var inputs []*mockInput
	if err := json.Unmarshal([]byte(`[
		{"table":"raw.events","alias":"ev","rows":[{"id":1},{"id":2}],"range":{"from":3,"to":5},"refresh":true},
		{"table":"raw.users","file":"`+file+`"},
		{"table":"raw.none","file":"`+empty+`","range":{"from":5,"to":5}}]`), &inputs); err != nil {
		t.Fatal(err)
	}
	if err := loadInputs(inputs); err != nil {
		t.Fatal(err)
	}
	g := &mockGateway{bucket: "raw", inputs: inputs, protocol: memproto.New().Session("run", "c", false)}
	srv := httptest.NewServer(http.HandlerFunc(g.handleHTTPRead))
	defer srv.Close()
	g.httpBase = srv.URL
	cfg, err := g.GetConfig(ctx, nil)
	if err != nil || len(cfg.InputTables) != 3 || cfg.InputTables[0].Alias != "ev" {
		t.Fatalf("GetConfig = %+v, %v", cfg, err)
	}

	users, err := g.OpenReader(ctx, &pb.OpenReaderRequest{Table: "users", OutputFormat: pb.DataFormat_FORMAT_PARQUET})
	if err != nil || users.Range != nil || users.FullRefresh {
		t.Fatalf("users = %+v, %v", users, err)
	}
	if chunk, err := g.nextChunk(users.ReaderId); err != nil || !strings.HasPrefix(string(chunk.Data), "PAR1") || chunk.RowsInChunk != 1 {
		t.Errorf("users: %+v, %v", chunk, err)
	}
	if _, err := g.OpenReader(ctx, &pb.OpenReaderRequest{Table: "other"}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("undeclared: %v", err)
	}

	ev, err := g.OpenReader(ctx, &pb.OpenReaderRequest{Table: "ev", OutputFormat: pb.DataFormat_FORMAT_JSONL})
	if err != nil || ev.Range.GetFromSnapshotId() != 3 || ev.Range.GetToSnapshotId() != 5 || !ev.FullRefresh || len(ev.Schema.Columns) != 1 {
		t.Fatalf("ev = %+v, %v", ev, err)
	}
	resp, err := http.Get(ev.HttpEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if strings.TrimSpace(string(body)) != "{\"id\":1}\n{\"id\":2}" || resp.Header.Get("X-Datuplet-Rows") != "2" || resp.Header.Get("X-Datuplet-Is-Last") != "true" {
		t.Errorf("ev: %q, %v", body, resp.Header)
	}
	if _, err := g.Commit(ctx, nil); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "ev") {
		t.Errorf("Commit before the acknowledgement: %v", err)
	}
	if resp, err := http.Get(ev.HttpEndpoint + "/ack"); err != nil {
		t.Fatal(err)
	} else if resp.Body.Close(); resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET ack = %d, want 405", resp.StatusCode)
	}
	for _, tc := range []struct {
		body string
		want int
	}{{`{"rows":1}`, http.StatusConflict}, {`{"rows":0}`, http.StatusConflict}, {`{}`, http.StatusBadRequest},
		{`{"rows":null}`, http.StatusBadRequest}, {`{"rows":2}`, http.StatusNoContent}} {
		resp, err := http.Post(ev.HttpEndpoint+"/ack", "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("ack %s = %d, want %d", tc.body, resp.StatusCode, tc.want)
		}
	}

	// An empty input is acknowledged with 0 rows, not by leaving them out.
	none, err := g.OpenReader(ctx, &pb.OpenReaderRequest{Table: "none", OutputFormat: pb.DataFormat_FORMAT_CSV})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.nextChunk(none.ReaderId); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		want int
	}{{`{}`, http.StatusBadRequest}, {`{"rows":0}`, http.StatusNoContent}} {
		resp, err := http.Post(none.HttpEndpoint+"/ack", "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("empty input: ack %s = %d, want %d", tc.body, resp.StatusCode, tc.want)
		}
	}
	if _, err := g.Commit(ctx, nil); err != nil {
		t.Errorf("Commit: %v", err)
	}
}
