package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

// create-project on a project that exists is a rerun of registration. When a
// later step fails it must undo nothing: the rollback of a fresh create deletes
// the project row, and the project's pipelines go with it.
func TestCreateProject_FailedRerunKeepsTheProject(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping DB-backed test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); err != nil {
		t.Fatal(err)
	}
	if err := pipelineapidb.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}

	var types []map[string]any
	for typ, relations := range authz.RequiredRelations {
		defs := map[string]any{}
		for _, rel := range relations {
			defs[rel] = map[string]any{}
		}
		types = append(types, map[string]any{"type": typ, "relations": defs})
	}
	const lakekeeperID = "11111111-1111-1111-1111-111111111111"
	var (
		failList, failWrite bool
		deletes             []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete:
			deletes = append(deletes, r.URL.Path)
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/project-list"):
			if failList {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"projects": []map[string]string{{"project-id": lakekeeperID, "project-name": "proj"}}})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/write"):
			if failWrite {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte("{}"))
		case r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"authorization_model": map[string]any{"type_definitions": types}})
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "key.pem")
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600); err != nil {
		t.Fatal(err)
	}
	create := func() error {
		return adminCreateProject(ctx, pool, []string{
			"--name", "proj", "--creator-user-id", uuid.NewString(), "--signing-key-file", keyFile,
			"--openfga-url", srv.URL, "--lakekeeper-url", srv.URL,
			"--openfga-store-id", "01ARZ3NDEKTSV4RRFFQ69G5FAV", "--openfga-model-id", "01ARZ3NDEKTSV4RRFFQ69G5FAW",
		})
	}

	// A fresh create that fails still removes its own row.
	failList = true
	if err := create(); err == nil {
		t.Fatal("create with Lakekeeper down passed")
	}
	if _, err := store.GetProjectByName(ctx, pool, "proj"); !errors.Is(err, store.ErrProjectNotFound) {
		t.Fatalf("project after a failed first create: %v, want ErrProjectNotFound", err)
	}

	failList = false
	if err := create(); err != nil {
		t.Fatalf("create: %v", err)
	}
	proj, err := store.GetProjectByName(ctx, pool, "proj")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreatePipeline(ctx, pool, proj.ID, "etl", "", []byte(`{"stages":[{"components":[{"name":"load"}]}]}`)); err != nil {
		t.Fatal(err)
	}

	for name, arm := range map[string]func(){
		"Lakekeeper lookup fails": func() { failList, failWrite = true, false },
		"grant write fails":       func() { failList, failWrite = false, true },
	} {
		arm()
		deletes = nil
		if err := create(); err == nil {
			t.Errorf("%s: the rerun passed", name)
		}
		if len(deletes) != 0 {
			t.Errorf("%s: the rerun deleted %v", name, deletes)
		}
		got, err := store.GetProjectByName(ctx, pool, "proj")
		if err != nil || got.ID != proj.ID {
			t.Fatalf("%s: project after the failed rerun: %v", name, err)
		}
		if pls, err := store.ListPipelines(ctx, pool, proj.ID); err != nil || len(pls) != 1 {
			t.Errorf("%s: pipelines after the failed rerun: %d, %v", name, len(pls), err)
		}
	}

	failList, failWrite = false, false
	if err := create(); err != nil {
		t.Fatalf("rerun with everything up: %v", err)
	}
}
