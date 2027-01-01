//go:build integration

package preview

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	iceberg "github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/testcontainers/testcontainers-go"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/lakekeepertest"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

const (
	// storeImage: the pin of charts/datuplet-dev/values.yaml.
	storeImage        = "docker.io/rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620"
	storeRootUser     = "pv-it-root"
	storeRootPassword = "pv-it-secret-pw"
	storeBucket       = "pv-it-bucket"
	lkAudience        = "datuplet-catalog"
)

// lakekeeperEnv is a real Lakekeeper with token authentication, OpenFGA
// authorization and one project whose admin is "admin".
type lakekeeperEnv struct {
	base, storeURL, projectID string
	az                        authz.Authorizer
	signer                    *tokens.Signer
}

func startLakekeeper(t *testing.T) *lakekeeperEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	stack := lakekeepertest.StartMigrated(t)
	ports := lakekeepertest.FreePorts(t, 3)
	storePort, lkPort, metricsPort := ports[0], ports[1], ports[2]
	e := &lakekeeperEnv{
		base:     fmt.Sprintf("http://127.0.0.1:%d", lkPort),
		storeURL: fmt.Sprintf("http://127.0.0.1:%d", storePort),
		signer:   testSigner(t),
	}

	lakekeepertest.StartContainer(ctx, t, testcontainers.ContainerRequest{
		Image: storeImage,
		Env: map[string]string{
			"RUSTFS_ACCESS_KEY": storeRootUser, "RUSTFS_SECRET_KEY": storeRootPassword,
			// Without the region, RustFS refuses a bucket created for it.
			"RUSTFS_REGION":         "local-01",
			"RUSTFS_ADDRESS":        fmt.Sprintf("127.0.0.1:%d", storePort),
			"RUSTFS_CONSOLE_ENABLE": "false",
			"RUSTFS_CHECK_UPDATE":   "false",
		},
	})
	lakekeepertest.WaitHTTP(ctx, t, e.storeURL+"/health/ready")
	mc, err := minio.New(fmt.Sprintf("127.0.0.1:%d", storePort), &minio.Options{
		Creds: credentials.NewStaticV4(storeRootUser, storeRootPassword, ""), Region: "local-01",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mc.MakeBucket(ctx, storeBucket, minio.MakeBucketOptions{Region: "local-01"}); err != nil {
		t.Fatalf("make bucket: %v", err)
	}

	var issuer *httptest.Server
	issuer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "openid-configuration") {
			_ = json.NewEncoder(w).Encode(map[string]string{"issuer": issuer.URL, "jwks_uri": issuer.URL + "/jwks"})
			return
		}
		_ = json.NewEncoder(w).Encode(tokens.JWKSFromPublicKey(e.signer.Public(), e.signer.KeyID))
	}))
	t.Cleanup(issuer.Close)

	env := maps.Clone(stack.LakekeeperEnv)
	maps.Copy(env, map[string]string{
		"LAKEKEEPER__LISTEN_PORT":               fmt.Sprint(lkPort),
		"LAKEKEEPER__METRICS_PORT":              fmt.Sprint(metricsPort),
		"LAKEKEEPER__OPENID_PROVIDER_URI":       issuer.URL,
		"LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS": "datuplet-api",
		"LAKEKEEPER__OPENID_AUDIENCE":           lkAudience,
		"LAKEKEEPER__OPENID_SUBJECT_CLAIM":      "sub",
	})
	lakekeepertest.StartContainer(ctx, t, testcontainers.ContainerRequest{
		Image: lakekeepertest.LakekeeperImage, Env: env, Cmd: []string{"serve"},
	})
	lakekeepertest.WaitHTTP(ctx, t, e.base+"/health")

	e.post(t, "/management/v1/bootstrap", map[string]any{"accept-terms-of-use": true}, nil)
	var project struct {
		ID string `json:"project-id"`
	}
	e.post(t, "/management/v1/project", map[string]any{"project-name": "p"}, &project)
	e.projectID = project.ID
	az, err := authz.Connect(ctx, stack.OpenFGAURL, "", lakekeepertest.StoreName, lakekeepertest.ModelVersion, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := authz.WriteAdminTuple(ctx, az, "admin", e.projectID); err != nil {
		t.Fatal(err)
	}
	e.az = az
	return e
}

func (e *lakekeeperEnv) token(sub string) (string, error) {
	return tokens.MintServiceToken(e.signer, tokens.ServiceTokenSpec{Subject: sub, Audience: lkAudience, Lifetime: time.Hour})
}

// post calls the management API as "admin" and decodes the answer into out.
func (e *lakekeeperEnv) post(t *testing.T, path string, body, out any) {
	t.Helper()
	tok, err := e.token("admin")
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, e.base+path, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	if e.projectID != "" {
		req.Header.Set("x-project-id", e.projectID)
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	rb, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		t.Fatalf("POST %s: HTTP %d: %s", path, resp.StatusCode, rb)
	}
	if out != nil {
		if err := json.Unmarshal(rb, out); err != nil {
			t.Fatalf("POST %s: decode %s: %v", path, rb, err)
		}
	}
}

func (e *lakekeeperEnv) createWarehouse(t *testing.T, name string) string {
	t.Helper()
	var out struct {
		ID string `json:"warehouse-id"`
	}
	e.post(t, "/management/v1/warehouse", map[string]any{
		"warehouse-name": name,
		"storage-profile": map[string]any{
			"type": "s3", "bucket": storeBucket, "key-prefix": name, "region": "local-01", "sts-enabled": true,
			"flavor": "s3-compat", "endpoint": e.storeURL, "path-style-access": true,
		},
		"storage-credential": map[string]any{
			"type": "s3", "credential-type": "access-key",
			"aws-access-key-id": storeRootUser, "aws-secret-access-key": storeRootPassword,
		},
		"delete-profile": map[string]any{"type": "hard"},
	}, &out)
	if out.ID == "" {
		t.Fatalf("warehouse %s has no id", name)
	}
	return out.ID
}

func (e *lakekeeperEnv) open(ctx context.Context, sub, warehouse string) (*catalogwriter.Client, error) {
	return catalogwriter.NewClient(ctx, catalogwriter.ClientConfig{
		URI: e.base + "/catalog", Warehouse: warehouse, ProjectID: e.projectID,
		TokenProvider: func(context.Context) (string, error) { return e.token(sub) },
	})
}

// hidden reports Lakekeeper's answer for a warehouse the caller may not see.
func hidden(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NoSuchWarehouseException")
}

// The run and sweeper grants, as Lakekeeper itself enforces them: each reaches
// its own warehouse only, and modify there is enough to purge a preview.
func TestGrantScope_RealLakekeeper(t *testing.T) {
	e := startLakekeeper(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	whID, otherID := e.createWarehouse(t, "wh"), e.createWarehouse(t, "wh2")

	id := uuid.New()
	if err := e.az.WriteTuples(ctx, authz.WarehouseTuples(id.String(), whID, authz.RelationCreate, authz.RelationWrite)); err != nil {
		t.Fatal(err)
	}
	run, err := e.open(ctx, id.String(), "wh")
	if err != nil {
		t.Fatalf("run opens its warehouse: %v", err)
	}
	const ns = "pv-raw"
	if err := run.Catalog.CreateNamespace(ctx, icebergtable.Identifier{ns}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	for _, name := range []string{"a", "b"} {
		if _, err := run.Catalog.CreateTable(ctx, icebergtable.Identifier{ns, name}, schema); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.open(ctx, "admin", "wh2"); err != nil {
		t.Fatalf("admin opens the other warehouse: %v", err)
	}
	if _, err := e.open(ctx, id.String(), "wh2"); !hidden(err) {
		t.Errorf("run opens another warehouse: err = %v, want no such warehouse", err)
	}
	if err := authz.RevokeSubject(ctx, e.az, authz.UserObject(id.String()).String(), nil); err != nil {
		t.Fatal(err)
	}

	svc := New(Deps{Authz: e.az, Signer: e.signer, Audience: lkAudience, Catalogs: NewRESTCatalogFactory(e.base + "/catalog")})
	p := &store.Preview{
		ID: id, LakekeeperProjectID: e.projectID, Warehouse: "wh", WarehouseID: otherID, ScratchNamespaces: []string{ns},
	}
	if err := svc.purgeNamespaces(ctx, p); !hidden(err) {
		t.Errorf("purge with the grant on another warehouse: err = %v, want no such warehouse", err)
	}
	p.WarehouseID = whID
	if err := svc.purgeNamespaces(ctx, p); err != nil {
		t.Fatalf("purge with modify on the warehouse: %v", err)
	}
	admin, err := e.open(ctx, "admin", "wh")
	if err != nil {
		t.Fatal(err)
	}
	if exists, err := admin.Catalog.CheckNamespaceExists(ctx, icebergtable.Identifier{ns}); err != nil || exists {
		t.Errorf("namespace exists after the purge = %v, %v", exists, err)
	}
}
