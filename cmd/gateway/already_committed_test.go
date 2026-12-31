package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipelineapi/auth"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

// A gateway whose run has already committed tells the component, and exits 0:
// the retry of the pod succeeded. Any other refusal of the begin exits 20.
func TestGatewayAlreadyCommittedExitsZero(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	keyPath, tokenPath := filepath.Join(dir, "key.pem"), filepath.Join(dir, "token")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	signer, err := tokens.LoadPrivateKeyFromPEMFile(keyPath, "k")
	if err != nil {
		t.Fatal(err)
	}
	run := uuid.NewString()
	token, err := tokens.MintRunToken(auth.WithCtxUser(context.Background(), &store.User{ID: uuid.New()}), signer,
		tokens.RunSpec{RunID: run, ProjectID: uuid.NewString(), Warehouse: "wh", Lifetime: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokenPath, []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RUN_ID", run)

	for name, tc := range map[string]struct {
		status int
		begin  any
		code   codes.Code
		exit   int
	}{
		"already committed": {http.StatusOK, commitproto.BeginResponse{AlreadyCommitted: &commitproto.CommitRecord{IntentID: uuid.New()}}, codes.AlreadyExists, 0},
		"run finished":      {http.StatusConflict, commitproto.Refusal{Kind: commitproto.KindRunFinished, Message: "finished"}, codes.Unavailable, gatewayExitApplication},
	} {
		for _, signalled := range []bool{true, false} {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var answer any = tokens.JWKSFromPublicKey(signer.Public(), "k")
				if path.Base(r.URL.Path) == "begin" {
					answer = tc.begin
					w.WriteHeader(tc.status)
				}
				json.NewEncoder(w).Encode(answer) //nolint:errcheck
			}))
			hold := time.Hour
			if !signalled {
				hold = 300 * time.Millisecond
			}
			plane := func(context.Context, datagateway.BootInfo) (datagateway.DataPlane, error) { return &nopPlane{}, nil }
			r := startGatewayWith(t, writeGatewayConfig(t), plane, hold, func(cfg *datagateway.Config, newPlane datagateway.DataPlaneFactory) (*datagateway.ServerV2, error) {
				cfg.RunID, cfg.RunTokenPath = run, tokenPath
				cfg.PipelineAPIJWKSURL, cfg.LakekeeperURL = api.URL+"/api/v1/auth/jwks.json", "http://lakekeeper.invalid"
				return datagateway.NewServerV2(cfg, newPlane)
			})
			if _, err := r.client.GetConfig(context.Background(), &pb.GetConfigRequest{}); status.Code(err) != tc.code {
				t.Errorf("%s: GetConfig = %v, want %v", name, err, tc.code)
			}
			if signalled {
				r.signals <- syscall.SIGTERM
			}
			if code := r.waitExit(t); code != tc.exit {
				t.Errorf("%s, signalled %v: exit = %d, want %d", name, signalled, code, tc.exit)
			}
			api.Close()
		}
	}
}
