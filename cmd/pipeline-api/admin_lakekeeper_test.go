package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestBuildWarehouseBody_S3(t *testing.T) {
	body, err := buildWarehouseBody(warehouseSpec{
		WarehouseName: "datuplet",
		Type:          "s3",
		S3: &s3Spec{
			Bucket:          "datuplet",
			Region:          "us-east-1",
			Endpoint:        "http://minio:9000",
			PathStyleAccess: true,
			StsEnabled:      true,
			AccessKey:       "ak",
			SecretKey:       "sk",
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if body["warehouse-name"] != "datuplet" {
		t.Errorf("warehouse-name = %v", body["warehouse-name"])
	}
	profile, ok := body["storage-profile"].(map[string]any)
	if !ok {
		t.Fatalf("storage-profile is not map[string]any: %T", body["storage-profile"])
	}
	if profile["type"] != "s3" {
		t.Errorf("type = %v, want s3", profile["type"])
	}
	if profile["bucket"] != "datuplet" {
		t.Errorf("bucket = %v", profile["bucket"])
	}
	if profile["region"] != "us-east-1" {
		t.Errorf("region = %v", profile["region"])
	}
	if profile["endpoint"] != "http://minio:9000" {
		t.Errorf("endpoint = %v", profile["endpoint"])
	}
	if profile["path-style-access"] != true {
		t.Errorf("path-style-access = %v", profile["path-style-access"])
	}
	if profile["sts-enabled"] != true {
		t.Errorf("sts-enabled = %v", profile["sts-enabled"])
	}
	cred, ok := body["storage-credential"].(map[string]any)
	if !ok {
		t.Fatalf("storage-credential is not map[string]any: %T", body["storage-credential"])
	}
	if cred["aws-access-key-id"] != "ak" {
		t.Errorf("access key = %v", cred["aws-access-key-id"])
	}
	if cred["aws-secret-access-key"] != "sk" {
		t.Errorf("secret key = %v", cred["aws-secret-access-key"])
	}
	if cred["type"] != "s3" {
		t.Errorf("credential type = %v", cred["type"])
	}
	if cred["credential-type"] != "access-key" {
		t.Errorf("credential-type = %v", cred["credential-type"])
	}
}

func TestBuildWarehouseBody_GCS(t *testing.T) {
	saKeyJSON := `{"type":"service_account","project_id":"my-proj","private_key":"X","client_email":"sa@x.iam"}`
	tests := []struct {
		name     string
		gcs      gcsSpec
		wantCred string
		wantKey  bool
	}{
		{
			name: "service-account-key",
			gcs: gcsSpec{
				Bucket:                "my-gcs-bucket",
				KeyPrefix:             "datuplet",
				StsEnabled:            true,
				CredentialType:        "service-account-key",
				ServiceAccountKeyJSON: saKeyJSON,
			},
			wantCred: "service-account-key",
			wantKey:  true,
		},
		{
			// system-identity (WIF) requires StsEnabled=true — see gcsSpec.Validate().
			name: "system-identity",
			gcs: gcsSpec{
				Bucket:         "my-gcs-bucket",
				KeyPrefix:      "datuplet",
				StsEnabled:     true,
				CredentialType: "system-identity",
			},
			wantCred: "gcp-system-identity",
			wantKey:  false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gcs := tc.gcs
			body, err := buildWarehouseBody(warehouseSpec{
				WarehouseName: "my-warehouse",
				Type:          "gcs",
				GCS:           &gcs,
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			profile, ok := body["storage-profile"].(map[string]any)
			if !ok {
				t.Fatalf("storage-profile is not map[string]any: %T", body["storage-profile"])
			}
			if profile["type"] != "gcs" {
				t.Errorf("type = %v, want gcs", profile["type"])
			}
			if profile["bucket"] != "my-gcs-bucket" {
				t.Errorf("bucket = %v", profile["bucket"])
			}
			if profile["key-prefix"] != "datuplet" {
				t.Errorf("key-prefix = %v", profile["key-prefix"])
			}
			if profile["sts-enabled"] != true {
				t.Errorf("sts-enabled = %v", profile["sts-enabled"])
			}
			cred, ok := body["storage-credential"].(map[string]any)
			if !ok {
				t.Fatalf("storage-credential is not map[string]any: %T", body["storage-credential"])
			}
			if cred["credential-type"] != tc.wantCred {
				t.Errorf("credential-type = %v, want %s", cred["credential-type"], tc.wantCred)
			}
			if !tc.wantKey {
				if _, hasKey := cred["key"]; hasKey {
					t.Fatal("system-identity body must NOT carry a key field")
				}
				return
			}
			keyObj, ok := cred["key"].(map[string]any)
			if !ok {
				t.Fatalf("key field is not map[string]any: %T", cred["key"])
			}
			if keyObj["project_id"] != "my-proj" {
				t.Errorf("project_id = %v", keyObj["project_id"])
			}
			if keyObj["client_email"] != "sa@x.iam" {
				t.Errorf("client_email = %v", keyObj["client_email"])
			}
		})
	}
}

// TestBuildWarehouseBodyRedactsInvalidGCSKeyJSON locks the redaction contract
// on the GCS service-account-key branch of buildWarehouseBody. The underlying
// json.Unmarshal error may quote fragments of the input — which can include a
// private key — so the wrapper must drop the inner error entirely and return
// only a generic message. Mirrors the manager.go-side
// TestEnsureGCSWarehouseInProjectRedactsInvalidKeyJSON.
func TestBuildWarehouseBodyRedactsInvalidGCSKeyJSON(t *testing.T) {
	const sentinel = "PRIVATE-KEY-DO-NOT-LEAK"
	_, err := buildWarehouseBody(warehouseSpec{
		WarehouseName: "wh",
		Type:          "gcs",
		GCS: &gcsSpec{
			Bucket:                "b",
			CredentialType:        "service-account-key",
			ServiceAccountKeyJSON: "{not-json " + sentinel + "}",
		},
	})
	if err == nil {
		t.Fatalf("expected error for malformed SA key JSON, got nil")
	}
	if strings.Contains(err.Error(), sentinel) {
		t.Fatalf("error message leaked SA-key content: %v", err)
	}
	if err.Error() != "invalid GCS service account key JSON" {
		t.Fatalf("expected exact redacted message, got %q", err.Error())
	}
}

func TestBuildWarehouseBody_InvalidSpec(t *testing.T) {
	tests := []struct {
		name string
		spec warehouseSpec
	}{
		{"unknown type", warehouseSpec{WarehouseName: "wh", Type: "azure"}},
		{"s3 type with nil S3 spec", warehouseSpec{WarehouseName: "wh", Type: "s3", S3: nil}},
		{"gcs type with nil GCS spec", warehouseSpec{WarehouseName: "wh", Type: "gcs", GCS: nil}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildWarehouseBody(tc.spec); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

// TestGCSSpecValidate exercises gcsSpec.Validate(): mutual exclusion, unknown
// credential type, and the fail-fast STS guard. system-identity (WIF) has no
// static credentials Lakekeeper can return verbatim, so sts-enabled=false is
// structurally invalid (empty CredentialType defaults to system-identity and is
// caught too); service-account-key + sts=false is intentionally allowed.
func TestGCSSpecValidate(t *testing.T) {
	tests := []struct {
		name    string
		spec    gcsSpec
		wantErr bool
	}{
		{"default (system-identity) with sts", gcsSpec{Bucket: "b", CredentialType: "", StsEnabled: true}, false},
		{"explicit system-identity with sts", gcsSpec{Bucket: "b", CredentialType: "system-identity", StsEnabled: true}, false},
		{"system-identity combined with SA key is mutually exclusive", gcsSpec{Bucket: "b", CredentialType: "system-identity", StsEnabled: true, ServiceAccountKeyJSON: "{...}"}, true},
		{"service-account-key without key file", gcsSpec{Bucket: "b", CredentialType: "service-account-key", ServiceAccountKeyJSON: ""}, true},
		{"service-account-key with key", gcsSpec{Bucket: "b", CredentialType: "service-account-key", ServiceAccountKeyJSON: "{...}"}, false},
		{"unknown credential type", gcsSpec{Bucket: "b", CredentialType: "passport"}, true},
		{"system-identity requires sts", gcsSpec{Bucket: "b", CredentialType: "system-identity", StsEnabled: false}, true},
		{"system-identity with sts passes", gcsSpec{Bucket: "b", CredentialType: "system-identity", StsEnabled: true}, false},
		{"empty credential type requires sts", gcsSpec{Bucket: "b", CredentialType: "", StsEnabled: false}, true},
		{"service-account-key allows sts disabled", gcsSpec{Bucket: "b", CredentialType: "service-account-key", ServiceAccountKeyJSON: `{"type":"service_account"}`, StsEnabled: false}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestServerAdminTupleWrite(t *testing.T) {
	var writeBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/changes"):
			fmt.Fprintln(w, `{"changes":[{"tuple_key":{"object":"server:abc-123-def-456-789a-bcdef0123456"}}]}`)
		case strings.HasSuffix(r.URL.Path, "/write"):
			b, _ := io.ReadAll(r.Body)
			writeBody = string(b)
			w.WriteHeader(200)
		}
	}))
	defer srv.Close()

	err := writeServerAdminTuple(context.Background(), srv.URL, "test-key", "store-uuid", "model-id")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(writeBody, `"authorization_model_id":"model-id"`) ||
		!strings.Contains(writeBody, `"user":"user:oidc~admin"`) ||
		!strings.Contains(writeBody, `"object":"server:abc-123-def-456-789a-bcdef0123456"`) {
		t.Fatalf("expected tuple write, got: %s", writeBody)
	}
}

// TestBootstrapGrantsServiceIdentityProjectAdmin exercises
// `grantServiceIdentityProjectAdminIfMissing`, which is the helper extracted
// from `adminLakekeeperBootstrap` so we can verify (without a real Lakekeeper):
//
//  1. On a non-default project + Check=false → exactly one Write follows.
//  2. On a non-default project + Check=true (idempotent re-run) → NO Write.
//  3. On the default lakekeeper project UUID → neither Check nor Write.
//  4. When fgaURL is empty → neither Check nor Write (local-mode-without-FGA).
//
// The helper is the unit-testable seam; the env-driven OPENFGA_URL skip lives
// in adminLakekeeperBootstrap itself (case 4 below mirrors what the caller
// does in that branch — calling the helper with fgaURL="").
func TestBootstrapGrantsServiceIdentityProjectAdmin(t *testing.T) {
	const (
		nonDefaultProjectID = "deadbeef-dead-beef-dead-beefdeadbeef"
		userSub             = bootstrapServiceSubject
		storeID             = "store-uuid"
		modelID             = "model-id"
	)

	t.Run("non-default project, missing tuple => Check then Write", func(t *testing.T) {
		var checks, writes int
		var checkBody, writeBody string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/check"):
				checks++
				b, _ := io.ReadAll(r.Body)
				checkBody = string(b)
				_, _ = w.Write([]byte(`{"allowed":false}`))
			case strings.HasSuffix(r.URL.Path, "/write"):
				writes++
				b, _ := io.ReadAll(r.Body)
				writeBody = string(b)
				w.WriteHeader(200)
			default:
				t.Errorf("unexpected request to %s", r.URL.Path)
				w.WriteHeader(404)
			}
		}))
		defer srv.Close()

		if err := grantServiceIdentityProjectAdminIfMissing(context.Background(),
			srv.URL, "test-key", storeID, modelID, userSub, nonDefaultProjectID); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if checks != 1 {
			t.Errorf("checks = %d, want 1", checks)
		}
		if writes != 1 {
			t.Errorf("writes = %d, want 1", writes)
		}
		for _, body := range []string{checkBody, writeBody} {
			if !strings.Contains(body, `"authorization_model_id":"`+modelID+`"`) {
				t.Errorf("body does not pin the model: %s", body)
			}
		}
		// The write must target user:oidc~<sub>, relation=project_admin,
		// object=project:<id>.
		if !strings.Contains(writeBody, `"user":"user:oidc~`+userSub+`"`) ||
			!strings.Contains(writeBody, `"relation":"project_admin"`) ||
			!strings.Contains(writeBody, `"object":"project:`+nonDefaultProjectID+`"`) {
			t.Fatalf("unexpected write body: %s", writeBody)
		}
	})

	t.Run("non-default project, existing tuple => Check only, no Write", func(t *testing.T) {
		var checks, writes int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/check"):
				checks++
				_, _ = w.Write([]byte(`{"allowed":true}`))
			case strings.HasSuffix(r.URL.Path, "/write"):
				writes++
				w.WriteHeader(200)
			default:
				t.Errorf("unexpected request to %s", r.URL.Path)
				w.WriteHeader(404)
			}
		}))
		defer srv.Close()

		if err := grantServiceIdentityProjectAdminIfMissing(context.Background(),
			srv.URL, "test-key", storeID, modelID, userSub, nonDefaultProjectID); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if checks != 1 {
			t.Errorf("checks = %d, want 1", checks)
		}
		if writes != 0 {
			t.Errorf("writes = %d, want 0 (idempotent re-run)", writes)
		}
	})

	t.Run("default lakekeeper project => skip entirely", func(t *testing.T) {
		var hits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits++
			w.WriteHeader(500)
		}))
		defer srv.Close()

		if err := grantServiceIdentityProjectAdminIfMissing(context.Background(),
			srv.URL, "test-key", storeID, modelID, userSub, defaultLakekeeperProjectUUID); err != nil {
			t.Fatalf("unexpected error on default-project skip: %v", err)
		}
		if hits != 0 {
			t.Errorf("hits = %d, want 0 (default project should be skipped)", hits)
		}
	})

	t.Run("empty fgaURL => skip entirely", func(t *testing.T) {
		if err := grantServiceIdentityProjectAdminIfMissing(context.Background(),
			"", "test-key", storeID, modelID, userSub, nonDefaultProjectID); err != nil {
			t.Fatalf("unexpected error on empty-fgaURL skip: %v", err)
		}
		// Nothing to assert beyond "no panic, no error" — there's no server to count
		// hits against. The caller's own OPENFGA_URL check is the primary guard;
		// the helper's defensive skip is belt-and-braces.
	})

	t.Run("write asks OpenFGA to ignore duplicates", func(t *testing.T) {
		var writes int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/check"):
				_, _ = w.Write([]byte(`{"allowed":false}`))
			case strings.HasSuffix(r.URL.Path, "/write"):
				writes++
				var body struct {
					Writes struct {
						OnDuplicate string `json:"on_duplicate"`
					} `json:"writes"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode write body: %v", err)
				}
				if body.Writes.OnDuplicate != "ignore" {
					t.Errorf("on_duplicate = %q, want ignore", body.Writes.OnDuplicate)
				}
				_, _ = w.Write([]byte(`{}`))
			}
		}))
		defer srv.Close()

		if err := grantServiceIdentityProjectAdminIfMissing(context.Background(),
			srv.URL, "test-key", storeID, modelID, userSub, nonDefaultProjectID); err != nil {
			t.Fatalf("grant: %v", err)
		}
		if writes != 1 {
			t.Errorf("writes = %d, want 1", writes)
		}
	})
}

// TestLakekeeperWarehouseExistsScopedByProject verifies that
// lakekeeperWarehouseExists scopes the GET /management/v1/warehouse probe by
// the caller-supplied projectID via the `x-project-id` header. Without this
// scoping, a warehouse named "datuplet" in the default project would yield a
// false-positive "already exists" on a re-run against a non-default project
// — which is exactly the live-test bug Slice 2 fixes.
func TestLakekeeperWarehouseExistsScopedByProject(t *testing.T) {
	const (
		defaultProjectID    = "00000000-0000-0000-0000-000000000000"
		nonDefaultProjectID = "019e3f40-test-uuid"
		errorProjectID      = "019e3f40-error-uuid"
	)

	var seenProjectIDs []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/management/v1/warehouse") {
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(404)
			return
		}
		pid := r.Header.Get("x-project-id")
		seenProjectIDs = append(seenProjectIDs, pid)
		w.Header().Set("Content-Type", "application/json")
		switch pid {
		case defaultProjectID:
			_, _ = w.Write([]byte(`{"warehouses":[{"name":"datuplet"}]}`))
		case nonDefaultProjectID:
			_, _ = w.Write([]byte(`{"warehouses":[]}`))
		case errorProjectID:
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("forbidden"))
		default:
			t.Errorf("unexpected x-project-id header: %q", pid)
			w.WriteHeader(400)
		}
	}))
	defer srv.Close()

	c := &http.Client{}

	// Non-default project: "datuplet" must NOT be reported as existing.
	exists, err := lakekeeperWarehouseExists(c, srv.URL, "fake-jwt", nonDefaultProjectID, "datuplet")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exists {
		t.Fatalf("warehouseExists(non-default, datuplet) = true; want false (the warehouse only exists in the default project)")
	}

	// Default project: "datuplet" IS present.
	exists, err = lakekeeperWarehouseExists(c, srv.URL, "fake-jwt", defaultProjectID, "datuplet")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !exists {
		t.Fatalf("warehouseExists(default, datuplet) = false; want true")
	}

	// Header presence assertion: every call must have carried x-project-id.
	if len(seenProjectIDs) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(seenProjectIDs))
	}
	if seenProjectIDs[0] != nonDefaultProjectID || seenProjectIDs[1] != defaultProjectID {
		t.Fatalf("x-project-id headers = %v; want [%s %s]", seenProjectIDs, nonDefaultProjectID, defaultProjectID)
	}

	// Diagnostic contract: when the probe fails, the error must include the
	// project ID so the operator knows which project produced the failure.
	_, err = lakekeeperWarehouseExists(c, srv.URL, "fake-jwt", errorProjectID, "datuplet")
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !strings.Contains(err.Error(), errorProjectID) {
		t.Fatalf("error %q must contain projectID %q", err.Error(), errorProjectID)
	}
}

// TestPostJSON_WarehouseError_RedactsBody verifies that when redactBodyOnError
// is true, the response body (which lakekeeper may echo from the request, e.g.
// an SA key JSON) is not included in the returned error string.
func TestPostJSON_WarehouseError_RedactsBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Echo the request body back in a 400 response, simulating a lakekeeper
		// debug-mode handler that mirrors the payload.
		body, _ := io.ReadAll(r.Body)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	secret := "TOPSECRET-private-key-content"
	payload := map[string]any{"private_key": secret}
	httpc := &http.Client{}

	// With redaction enabled: secret must NOT appear in the error.
	err := postJSON(httpc, srv.URL, "", payload, http.StatusCreated, true)
	if err == nil {
		t.Fatal("expected error for unexpected status, got nil")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("error must not contain sensitive body content; got: %v", err)
	}
	if !strings.Contains(err.Error(), "redacted") {
		t.Errorf("error should mention redaction; got: %v", err)
	}

	// With redaction disabled: the body IS included (existing behaviour).
	err = postJSON(httpc, srv.URL, "", payload, http.StatusCreated, false)
	if err == nil {
		t.Fatal("expected error for unexpected status, got nil")
	}
	// The echoed payload will contain the key name; body is not redacted here.
	if !strings.Contains(err.Error(), "400") {
		t.Errorf("non-redacted error should include status code; got: %v", err)
	}
}

// TestWarehouseBodyAllowsV3: S3 and GCS warehouses allow format versions 1-3
// and default new tables to v3.
func TestWarehouseBodyAllowsV3(t *testing.T) {
	for _, spec := range []warehouseSpec{
		{WarehouseName: "wh", Type: "s3", S3: &s3Spec{Bucket: "b", Endpoint: "http://minio:9000", AccessKey: "ak", SecretKey: "sk"}},
		{WarehouseName: "wh", Type: "gcs", GCS: &gcsSpec{Bucket: "b", StsEnabled: true, CredentialType: "system-identity"}},
	} {
		body, err := buildWarehouseBody(spec)
		if err != nil {
			t.Fatalf("%s: %v", spec.Type, err)
		}
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), `"allowed-format-versions":[1,2,3]`) || !strings.Contains(string(b), `"default-format-version":3`) {
			t.Errorf("%s body lacks the v3 format-version policy: %s", spec.Type, b)
		}
	}
}
