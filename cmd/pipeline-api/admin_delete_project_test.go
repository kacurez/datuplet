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
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

// A project with a prepared commit is refused before OpenFGA, Lakekeeper or the
// database is changed. Once the commit is resolved the deletion starts, and no
// gateway prepares another one: not during it, and not after it failed midway,
// which a rerun continues.
func TestDeleteProject_UnresolvedCommit(t *testing.T) {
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
	proj, err := store.CreateProject(ctx, pool, "proj")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetLakekeeperProjectID(ctx, pool, proj.ID, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	pl, err := store.CreatePipeline(ctx, pool, proj.ID, "etl", "", []byte(`{"stages":[{"components":[{"name":"load"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	run := uuid.New()
	if _, err := store.CreateRun(ctx, pool, store.CreateRunOpts{ID: run, ProjectID: proj.ID, PipelineID: pl.ID}); err != nil {
		t.Fatal(err)
	}
	b, err := store.BeginComponent(ctx, pool, run, "load")
	if err != nil {
		t.Fatal(err)
	}
	intent, err := store.PrepareCommit(ctx, pool, run, "load", b.Epoch, commitproto.Intent{})
	if err != nil {
		t.Fatal(err)
	}
	late := uuid.New()
	if _, err := store.CreateRun(ctx, pool, store.CreateRunOpts{ID: late, ProjectID: proj.ID, PipelineID: pl.ID}); err != nil {
		t.Fatal(err)
	}

	// One server stands in for OpenFGA, which only serves its model, and
	// Lakekeeper.
	var types []map[string]any
	for typ, relations := range authz.RequiredRelations {
		defs := map[string]any{}
		for _, rel := range relations {
			defs[rel] = map[string]any{}
		}
		types = append(types, map[string]any{"type": typ, "relations": defs})
	}
	var (
		started, lakekeeperUp bool
		lateEpoch             int64
		lakekeeperCalls       int
	)
	wantFenced := func(when string) {
		_, err := store.PrepareCommit(ctx, pool, late, "load", lateEpoch, commitproto.Intent{})
		if !errors.Is(err, store.ErrProjectDeleting) {
			t.Errorf("prepare %s: %v, want ErrProjectDeleting", when, err)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			if !started {
				t.Errorf("%s %s: the refusal must come first", r.Method, r.URL.Path)
			}
			wantFenced("during " + r.Method + " " + r.URL.Path)
		}
		if r.Method == http.MethodDelete {
			lakekeeperCalls++
			if !lakekeeperUp {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"authorization_model": map[string]any{"type_definitions": types}})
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

	del := func() error {
		return adminDeleteProject(ctx, pool, []string{
			"--name", "proj", "--creator-user-id", uuid.NewString(), "--signing-key-file", keyFile,
			"--openfga-url", srv.URL, "--lakekeeper-url", srv.URL,
			"--openfga-store-id", "01ARZ3NDEKTSV4RRFFQ69G5FAV", "--openfga-model-id", "01ARZ3NDEKTSV4RRFFQ69G5FAW",
		})
	}
	if err := del(); !errors.Is(err, store.ErrIntentUnresolved) {
		t.Fatalf("err = %v, want ErrIntentUnresolved", err)
	}
	if _, err := store.GetProjectByID(ctx, pool, proj.ID); err != nil {
		t.Errorf("project after the refusal: %v", err)
	}

	if err := store.CompleteCommit(ctx, pool, run, "load", b.Epoch, intent.IntentID, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpdateRunPhase(ctx, pool, run, store.UpdateRunPhaseOpts{Phase: "Succeeded"}); err != nil {
		t.Fatal(err)
	}
	if b, err = store.BeginComponent(ctx, pool, late, "load"); err != nil {
		t.Fatal(err)
	}
	started, lateEpoch = true, b.Epoch
	if err := del(); err == nil || lakekeeperCalls != 1 {
		t.Fatalf("deletion with Lakekeeper failing: err = %v after %d calls", err, lakekeeperCalls)
	}
	wantFenced("after the failed deletion")
	lakekeeperUp = true
	if err := del(); err != nil {
		t.Fatalf("rerun: %v", err)
	}
	if _, err := store.GetProjectByID(ctx, pool, proj.ID); !errors.Is(err, store.ErrProjectNotFound) {
		t.Errorf("project after the rerun: %v", err)
	}
}
