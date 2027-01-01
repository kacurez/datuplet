package datagateway

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway/format"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func TestResolveSecretRefsInConfig(t *testing.T) {
	tests := []struct {
		name         string
		files        map[string]string // written under SecretsDir
		noSecretsDir bool              // leave SecretsDir empty
		cfg          string
		wantRaw      string         // exact bytes after resolve, when non-empty
		wantMap      map[string]any // parsed result, when non-nil
		wantErrName  string         // error must mention this secret name
	}{
		{
			name:    "replaces refs",
			files:   map[string]string{"db_password": "hunter2\n"},
			cfg:     `{"password":"$[db_password]","user":"alice"}`,
			wantMap: map[string]any{"password": "hunter2", "user": "alice"},
		},
		{
			name:    "no refs leaves config untouched",
			cfg:     `{"user":"alice"}`,
			wantRaw: `{"user":"alice"}`,
		},
		{
			name:         "refs present but SecretsDir empty errors",
			noSecretsDir: true,
			cfg:          `{"password":"$[needs_a_file]"}`,
			wantErrName:  "needs_a_file",
		},
		{
			name:        "missing secret file errors",
			cfg:         `{"password":"$[nope]"}`,
			wantErrName: "nope",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{RunID: "run-1", ComponentCfg: []byte(tc.cfg)}
			if !tc.noSecretsDir {
				cfg.SecretsDir = t.TempDir()
				for name, body := range tc.files {
					if err := os.WriteFile(filepath.Join(cfg.SecretsDir, name), []byte(body), 0o400); err != nil {
						t.Fatalf("write secret: %v", err)
					}
				}
			}

			err := resolveSecretRefsInConfig(cfg)
			if tc.wantErrName != "" {
				if err == nil {
					t.Fatal("expected error")
				}
				if !strings.Contains(err.Error(), tc.wantErrName) {
					t.Errorf("error missing secret name %q: %v", tc.wantErrName, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveSecretRefsInConfig: %v", err)
			}
			if tc.wantRaw != "" && string(cfg.ComponentCfg) != tc.wantRaw {
				t.Errorf("ComponentCfg mutated when no refs present: %s", cfg.ComponentCfg)
			}
			if tc.wantMap != nil {
				var got map[string]any
				if err := json.Unmarshal(cfg.ComponentCfg, &got); err != nil {
					t.Fatalf("unmarshal resolved cfg: %v", err)
				}
				for k, want := range tc.wantMap {
					if got[k] != want {
						t.Errorf("%s got %v, want %v", k, got[k], want)
					}
				}
			}
		})
	}
}

func createTestServerV2(t *testing.T) (*ServerV2, string) {
	tmpDir, err := os.MkdirTemp("", "gateway-v2-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	cfg := &Config{
		RunID:         "test-exec",
		ComponentName: "test-component",
		Outputs:       []iospec.Output{{Bucket: "raw"}},
		Inputs:        []iospec.Input{{Bucket: "raw"}, {Table: "raw.a", Alias: "x"}, {Table: "staging.b"}},
		LocalDataDir:  tmpDir, // local data prefixes on the fake plane
	}

	return mustNewServerV2(t, cfg), tmpDir
}

// mustNewServerV2 builds a server on a fresh fake data plane.
func mustNewServerV2(t *testing.T, cfg *Config) *ServerV2 {
	t.Helper()
	s, err := NewServerV2(cfg, fakeFactory(newFakeDataPlane()))
	if err != nil {
		t.Fatalf("NewServerV2: %v", err)
	}
	return s
}

func TestServerV2_GetConfig(t *testing.T) {
	server, tmpDir := createTestServerV2(t)
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	resp, err := server.GetConfig(ctx, &pb.GetConfigRequest{})
	if err != nil {
		t.Fatalf("GetConfig error: %v", err)
	}

	if resp.ExecutionId != "test-exec" {
		t.Errorf("ExecutionId = %q, want %q", resp.ExecutionId, "test-exec")
	}
	if resp.ComponentName != "test-component" {
		t.Errorf("ComponentName = %q, want %q", resp.ComponentName, "test-component")
	}
	if !slices.Equal(resp.InputBuckets, []string{"raw", "staging"}) || !slices.Equal(resp.OutputBuckets, []string{"raw"}) {
		t.Errorf("buckets = %v / %v, want [raw staging] / [raw]", resp.InputBuckets, resp.OutputBuckets)
	}
	if in := resp.InputTables; len(in) != 2 ||
		in[0].Bucket != "raw" || in[0].Table != "a" || in[0].Alias != "x" ||
		in[1].Bucket != "staging" || in[1].Table != "b" || in[1].Alias != "" {
		t.Errorf("input tables = %v, want raw.a as x, staging.b", in)
	}
}

func TestServerV2_GetConfig_Outputs(t *testing.T) {
	server := mustNewServerV2(t, &Config{Outputs: []iospec.Output{
		{Bucket: "raw", Write: &iospec.Write{Mode: "append"}},
		{Table: "curated.a", Alias: "x"},
		{Table: "raw.b", Write: &iospec.Write{Mode: "append"}},
	}})
	get := func() *pb.ComponentConfig {
		resp, err := server.GetConfig(context.Background(), &pb.GetConfigRequest{})
		if err != nil {
			t.Fatalf("GetConfig error: %v", err)
		}
		return resp
	}
	resp := get()
	oc := resp.OutputConfig
	if !slices.Equal(resp.OutputBuckets, []string{"raw", "curated"}) || oc.DefaultBucket != "raw" {
		t.Errorf("buckets = %v, default %q, want [raw curated], raw", resp.OutputBuckets, oc.DefaultBucket)
	}
	if len(oc.Buckets) != 1 || oc.Buckets[0].Name != "raw" || oc.Buckets[0].WriteMode != "append" {
		t.Errorf("bucket outputs = %v, want raw append", oc.Buckets)
	}
	if tb := oc.Tables; len(tb) != 2 ||
		tb[0].Bucket != "curated" || tb[0].Name != "a" || tb[0].Alias != "x" || tb[0].WriteMode != "replace" ||
		tb[1].Bucket != "raw" || tb[1].Name != "b" || tb[1].Alias != "" || tb[1].WriteMode != "append" {
		t.Errorf("table outputs = %v, want curated.a as x replace, raw.b append", tb)
	}

	server.config.Outputs = append(server.config.Outputs, iospec.Output{Bucket: "other"})
	if got := get().OutputConfig.DefaultBucket; got != "" {
		t.Errorf("default bucket with two bucket outputs = %q, want none", got)
	}
}

// TestServerV2_GetConfig_OutputTableColumns proves an output table's
// explicit column mapping (iospec.Output.Columns) survives
// the trip into the proto ComponentConfig response.
func TestServerV2_GetConfig_OutputTableColumns(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gateway-v2-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cfg := &Config{
		RunID:         "test-exec",
		ComponentName: "test-component",
		Outputs: []iospec.Output{
			{
				Table: "curated.summary",
				Write: &iospec.Write{Mode: "append"},
				Columns: []iospec.Column{
					{Name: "id", Type: "int"},
					{Name: "note", Type: "string"},
				},
			},
			{
				Table: "curated.no_mapping",
				Write: &iospec.Write{Mode: "append"},
			},
		},
	}
	server := mustNewServerV2(t, cfg)

	ctx := context.Background()
	resp, err := server.GetConfig(ctx, &pb.GetConfigRequest{})
	if err != nil {
		t.Fatalf("GetConfig error: %v", err)
	}

	if len(resp.OutputConfig.Tables) != 2 {
		t.Fatalf("want 2 output tables, got %d", len(resp.OutputConfig.Tables))
	}

	withCols := resp.OutputConfig.Tables[0]
	if len(withCols.Columns) != 2 {
		t.Fatalf("want 2 columns on %q, got %d", withCols.Name, len(withCols.Columns))
	}
	if withCols.Columns[0].Name != "id" || withCols.Columns[0].Type != "int" {
		t.Errorf("columns[0] = %+v, want {id int}", withCols.Columns[0])
	}
	if withCols.Columns[1].Name != "note" || withCols.Columns[1].Type != "string" {
		t.Errorf("columns[1] = %+v, want {note string}", withCols.Columns[1])
	}

	noMapping := resp.OutputConfig.Tables[1]
	if len(noMapping.Columns) != 0 {
		t.Errorf("want 0 columns on %q, got %d", noMapping.Name, len(noMapping.Columns))
	}
}

// OpenWriter resolves the bucket of a bare table name from the only bucket
// output, or from the table output of that name.
func TestServerV2_OpenWriter(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(*ServerV2)
		table      string
		wantBucket string
	}{
		{
			name:       "uses the only bucket output",
			table:      "output",
			wantBucket: "raw",
		},
		{
			name: "declared table resolves its bucket",
			setup: func(s *ServerV2) {
				s.config.Outputs = []iospec.Output{{Table: "declared.orders"}}
			},
			table:      "orders",
			wantBucket: "declared",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, tmpDir := createTestServerV2(t)
			defer os.RemoveAll(tmpDir)
			if tc.setup != nil {
				tc.setup(server)
			}

			resp, err := server.OpenWriter(context.Background(), &pb.OpenWriterRequest{
				Table:       tc.table,
				InputFormat: pb.DataFormat_FORMAT_CSV,
			})
			if err != nil {
				t.Fatalf("OpenWriter error: %v", err)
			}
			if resp.WriterId == "" {
				t.Fatal("WriterId should not be empty")
			}

			server.mu.RLock()
			ws, ok := server.writers[resp.WriterId]
			server.mu.RUnlock()
			if !ok {
				t.Fatal("writer should be stored")
			}
			if ws.bucket != tc.wantBucket {
				t.Errorf("bucket = %q, want %q", ws.bucket, tc.wantBucket)
			}
			if ws.table != tc.table {
				t.Errorf("table = %q, want %q", ws.table, tc.table)
			}
		})
	}
}

func TestServerV2_MissingRequiredFields(t *testing.T) {
	tests := []struct {
		name    string
		call    func(*ServerV2) error
		wantSub string
	}{
		{"OpenWriter without table", func(s *ServerV2) error {
			_, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Bucket: "raw"})
			return err
		}, "table is required"},
		{"OpenReader without table", func(s *ServerV2) error {
			_, err := s.OpenReader(context.Background(), &pb.OpenReaderRequest{Bucket: "raw"})
			return err
		}, "table is required for reads"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, tmpDir := createTestServerV2(t)
			defer os.RemoveAll(tmpDir)

			err := tc.call(server)
			if err == nil {
				t.Fatal("expected an error for the missing field")
			}
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("code = %s, want InvalidArgument", status.Code(err))
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error %q does not contain %q", err, tc.wantSub)
			}
		})
	}
}

func TestServerV2_OpenWriter_RequiresBackend(t *testing.T) {
	// Server without lakekeeper resolver and without a local data dir
	// rejects OpenWriter — there's no place for parquet to land.
	server := mustNewServerV2(t, &Config{
		RunID:         "test-exec",
		ComponentName: "test-component",
		Outputs:       []iospec.Output{{Bucket: "raw"}},
		// No LakekeeperURL, no LocalDataDir.
	})

	_, err := server.OpenWriter(context.Background(), &pb.OpenWriterRequest{
		Table:       "output",
		InputFormat: pb.DataFormat_FORMAT_CSV,
	})
	if err == nil {
		t.Fatal("expected error when no backend is configured")
	}
	if !strings.Contains(err.Error(), "no storage backend configured") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestServerV2_WriteChunk(t *testing.T) {
	server, tmpDir := createTestServerV2(t)
	defer os.RemoveAll(tmpDir)

	// Create output directory
	outputDir := filepath.Join(tmpDir, "output")
	os.MkdirAll(outputDir, 0755)

	ctx := context.Background()

	// Open writer
	openResp, err := server.OpenWriter(ctx, &pb.OpenWriterRequest{
		Table:       "output",
		InputFormat: pb.DataFormat_FORMAT_CSV,
	})
	if err != nil {
		t.Fatalf("OpenWriter error: %v", err)
	}

	// Write CSV chunk
	csvData := []byte("id,name\n1,Alice\n2,Bob\n")
	writeResp, err := server.WriteChunk(ctx, &pb.WriteChunkRequest{
		WriterId: openResp.WriterId,
		Data:     csvData,
	})
	if err != nil {
		t.Fatalf("WriteChunk error: %v", err)
	}

	if writeResp.RowsAccepted != 2 {
		t.Errorf("RowsAccepted = %d, want 2", writeResp.RowsAccepted)
	}

	// Verify schema was inferred
	if writeResp.InferredSchema == nil {
		t.Error("InferredSchema should be populated on first chunk")
	}
}

func TestServerV2_CloseWriter(t *testing.T) {
	server, tmpDir := createTestServerV2(t)
	defer os.RemoveAll(tmpDir)

	// Create output directory
	outputDir := filepath.Join(tmpDir, "output")
	os.MkdirAll(outputDir, 0755)

	ctx := context.Background()

	// Open writer
	openResp, err := server.OpenWriter(ctx, &pb.OpenWriterRequest{
		Table:       "output",
		InputFormat: pb.DataFormat_FORMAT_CSV,
	})
	if err != nil {
		t.Fatalf("OpenWriter error: %v", err)
	}

	// Write chunk
	csvData := []byte("id,name\n1,Alice\n")
	server.WriteChunk(ctx, &pb.WriteChunkRequest{
		WriterId: openResp.WriterId,
		Data:     csvData,
	})

	// Close writer
	closeResp, err := server.CloseWriter(ctx, &pb.CloseWriterRequest{
		WriterId: openResp.WriterId,
	})
	if err != nil {
		t.Fatalf("CloseWriter error: %v", err)
	}

	if closeResp.TotalRows == 0 {
		t.Error("TotalRows should be > 0")
	}

	// Verify writer is still in map (Commit removes it, not CloseWriter)
	// Writers remain in map after Close so Commit can process them
	server.mu.RLock()
	_, ok := server.writers[openResp.WriterId]
	server.mu.RUnlock()

	if !ok {
		t.Error("writer should still be in map after close (Commit needs it)")
	}
}

func TestServerV2_Commit(t *testing.T) {
	server, tmpDir := createTestServerV2(t)
	defer os.RemoveAll(tmpDir)

	// Create output directory
	outputDir := filepath.Join(tmpDir, "output")
	os.MkdirAll(outputDir, 0755)

	ctx := context.Background()

	// Open and write to writer
	openResp, err := server.OpenWriter(ctx, &pb.OpenWriterRequest{
		Table:       "output",
		InputFormat: pb.DataFormat_FORMAT_CSV,
	})
	if err != nil {
		t.Fatalf("OpenWriter error: %v", err)
	}

	csvData := []byte("id,name\n1,Alice\n")
	_, err = server.WriteChunk(ctx, &pb.WriteChunkRequest{
		WriterId: openResp.WriterId,
		Data:     csvData,
	})
	if err != nil {
		t.Fatalf("WriteChunk error: %v", err)
	}
	if _, err := server.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: openResp.WriterId}); err != nil {
		t.Fatalf("CloseWriter error: %v", err)
	}

	// Commit
	commitResp, err := server.Commit(ctx, &pb.CommitRequest{})
	if err != nil {
		t.Fatalf("Commit error: %v", err)
	}

	if !commitResp.Success {
		t.Errorf("Commit should succeed, got Success=%v, Error=%q",
			commitResp.Success, commitResp.Error)
	}
}

func TestProtoDataFormatMapping(t *testing.T) {
	tests := []struct {
		proto  pb.DataFormat
		format format.DataFormat
	}{
		{pb.DataFormat_FORMAT_CSV, format.FormatCSV},
		{pb.DataFormat_FORMAT_JSON, format.FormatJSON},
		{pb.DataFormat_FORMAT_JSONL, format.FormatJSONL},
		{pb.DataFormat_FORMAT_PARQUET, format.FormatParquet},
		{pb.DataFormat_FORMAT_ARROW_IPC, format.FormatArrowIPC},
		{pb.DataFormat_FORMAT_UNSPECIFIED, format.FormatUnknown},
	}

	for _, tt := range tests {
		t.Run(tt.proto.String(), func(t *testing.T) {
			if got := protoToDataFormat(tt.proto); got != tt.format {
				t.Errorf("protoToDataFormat(%v) = %v, want %v", tt.proto, got, tt.format)
			}
			if got := dataFormatToProto(tt.format); got != tt.proto {
				t.Errorf("dataFormatToProto(%v) = %v, want %v", tt.format, got, tt.proto)
			}
		})
	}
}

func TestSchemaConversion(t *testing.T) {
	// Test proto -> schema -> proto roundtrip
	protoSchema := &pb.Schema{
		Columns: []*pb.ColumnDef{
			{Name: "id", Type: "int64", Nullable: false},
			{Name: "name", Type: "string", Nullable: true},
			{Name: "price", Type: "float64", Nullable: true},
		},
	}

	// Convert to gateway schema
	gatewaySchema, err := protoToSchema(protoSchema)
	if err != nil {
		t.Fatalf("protoToSchema error: %v", err)
	}

	if gatewaySchema.NumColumns() != 3 {
		t.Errorf("NumColumns() = %d, want 3", gatewaySchema.NumColumns())
	}

	// Convert back to proto
	resultProto := schemaToProto(gatewaySchema)
	if len(resultProto.Columns) != 3 {
		t.Errorf("columns count = %d, want 3", len(resultProto.Columns))
	}

	// Verify columns match
	for i, col := range protoSchema.Columns {
		if resultProto.Columns[i].Name != col.Name {
			t.Errorf("column %d name = %q, want %q", i, resultProto.Columns[i].Name, col.Name)
		}
	}
}

// ============================================================================
// validateRunTokenForBoot integration tests
// ============================================================================

// rfc017MakeJWKS builds a minimal JWKS JSON document for a single RSA key.
func rfc017MakeJWKS(kid string, pub *rsa.PublicKey) []byte {
	type jwkEntry struct {
		Kty string `json:"kty"`
		Kid string `json:"kid"`
		N   string `json:"n"`
		E   string `json:"e"`
	}
	type jwksDoc struct {
		Keys []jwkEntry `json:"keys"`
	}
	eBytes := new(big.Int).SetInt64(int64(pub.E)).Bytes()
	doc := jwksDoc{Keys: []jwkEntry{{
		Kty: "RSA",
		Kid: kid,
		N:   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(eBytes),
	}}}
	b, _ := json.Marshal(doc)
	return b
}

// rfc017GenKey generates a 2048-bit RSA key; fatal on error.
func rfc017GenKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	return priv
}

// rfc017MintToken mints a valid RS256 run-token JWT signed by priv.
func rfc017MintToken(t *testing.T, priv *rsa.PrivateKey, kid, runID, warehouse, projectID string) string {
	t.Helper()
	now := time.Now()
	claims := jwt.MapClaims{
		"iss":        "datuplet-api",
		"aud":        "datuplet-catalog",
		"sub":        runID,
		"run_id":     runID,
		"token_kind": "run",
		"project_id": projectID,
		"warehouse":  warehouse,
		"iat":        now.Unix(),
		"nbf":        now.Unix(),
		"exp":        now.Add(24 * time.Hour).Unix(),
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = kid
	signed, err := tok.SignedString(priv)
	if err != nil {
		t.Fatalf("jwt.SignedString: %v", err)
	}
	return signed
}

// pipelineAPI serves jwks at the path of pipeline-api, whose URL it returns,
// and the commit protocol of store.
func pipelineAPI(t *testing.T, jwks []byte, store http.Handler) (jwksURL string) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc(jwksPath, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(jwks) //nolint:errcheck
	})
	mux.Handle(commitproto.RoutePrefix+"/", store)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL + jwksPath
}

// TestValidateRunTokenForBoot_HappyPath verifies that validateRunTokenForBoot
// returns populated ValidatedClaims when given a correctly-signed token whose
// run_id matches the RUN_ID env.
func TestValidateRunTokenForBoot_HappyPath(t *testing.T) {
	const kid = "test-key-1"
	const runID = "run-abc-123"
	const warehouse = "my-warehouse"
	const projectID = "proj-uuid-456"

	priv := rfc017GenKey(t)
	jwksBody := rfc017MakeJWKS(kid, &priv.PublicKey)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(jwksBody) //nolint:errcheck
	}))
	defer srv.Close()

	tokenStr := rfc017MintToken(t, priv, kid, runID, warehouse, projectID)

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(tokenStr+"\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	t.Setenv("RUN_ID", runID)

	cfg := &Config{
		RunTokenPath:       tokenFile,
		PipelineAPIJWKSURL: srv.URL,
	}

	claims, rawJWT, err := validateRunTokenForBoot(cfg)
	if err != nil {
		t.Fatalf("validateRunTokenForBoot: %v", err)
	}
	if claims == nil {
		t.Fatal("claims must be non-nil on success")
	}
	if claims.Warehouse != warehouse {
		t.Errorf("Warehouse = %q, want %q", claims.Warehouse, warehouse)
	}
	if claims.ProjectID != projectID {
		t.Errorf("ProjectID = %q, want %q", claims.ProjectID, projectID)
	}
	if claims.RunID != runID {
		t.Errorf("RunID = %q, want %q", claims.RunID, runID)
	}
	if rawJWT == "" {
		t.Error("rawJWT must be non-empty")
	}
	// rawJWT must equal the token string (trimmed)
	if strings.TrimSpace(rawJWT) != tokenStr {
		t.Errorf("rawJWT does not match minted token")
	}
}

// TestValidateRunTokenForBoot_TamperedSignature verifies that a token signed
// with a different key (not in the JWKS) is rejected.
func TestValidateRunTokenForBoot_TamperedSignature(t *testing.T) {
	const kid = "test-key-1"
	const runID = "run-tampered"

	legit := rfc017GenKey(t)
	attacker := rfc017GenKey(t)

	// JWKS serves the legit public key, but token is signed with attacker's key.
	jwksBody := rfc017MakeJWKS(kid, &legit.PublicKey)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(jwksBody) //nolint:errcheck
	}))
	defer srv.Close()

	// Sign with attacker key but claim kid of legit key.
	tokenStr := rfc017MintToken(t, attacker, kid, runID, "wh", "proj")

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(tokenStr), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	t.Setenv("RUN_ID", runID)

	cfg := &Config{
		RunTokenPath:       tokenFile,
		PipelineAPIJWKSURL: srv.URL,
	}

	_, _, err := validateRunTokenForBoot(cfg)
	if err == nil {
		t.Fatal("expected error for tampered signature, got nil")
	}
	// Should mention check 1 (signature/parse)
	if !strings.Contains(err.Error(), "check 1") {
		t.Errorf("error should reference check 1 (signature), got: %v", err)
	}
}

// TestValidateRunTokenForBoot_RunIDMismatch verifies that check 8 fires when
// run_id in the JWT does not match the RUN_ID env.
func TestValidateRunTokenForBoot_RunIDMismatch(t *testing.T) {
	const kid = "test-key-1"
	const jwtRunID = "run-from-jwt"
	const envRunID = "run-different-env"

	priv := rfc017GenKey(t)
	jwksBody := rfc017MakeJWKS(kid, &priv.PublicKey)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(jwksBody) //nolint:errcheck
	}))
	defer srv.Close()

	tokenStr := rfc017MintToken(t, priv, kid, jwtRunID, "wh", "proj")

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(tokenStr), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	t.Setenv("RUN_ID", envRunID) // deliberately different from jwtRunID

	cfg := &Config{
		RunTokenPath:       tokenFile,
		PipelineAPIJWKSURL: srv.URL,
	}

	_, _, err := validateRunTokenForBoot(cfg)
	if err == nil {
		t.Fatal("expected error for run_id mismatch, got nil")
	}
	if !strings.Contains(err.Error(), "check 8") {
		t.Errorf("error should reference check 8 (run_id mismatch), got: %v", err)
	}
}

// TestValidateRunTokenForBoot_MissingRUNID verifies that an unset RUN_ID env
// causes validateRunTokenForBoot to return an error rather than panicking.
func TestValidateRunTokenForBoot_MissingRUNID(t *testing.T) {
	// Ensure RUN_ID is unset for this test.
	t.Setenv("RUN_ID", "")

	cfg := &Config{
		RunTokenPath:       "/some/path",
		PipelineAPIJWKSURL: "http://localhost:9999/jwks.json",
	}

	_, _, err := validateRunTokenForBoot(cfg)
	if err == nil {
		t.Fatal("expected error when RUN_ID is unset")
	}
	if !strings.Contains(err.Error(), "RUN_ID") {
		t.Errorf("error should mention RUN_ID, got: %v", err)
	}
}

// Ensure the test file uses context (avoids unused import if no other test needs it).
var _ = context.Background

func TestGetConfigAdvertisesVariantAsString(t *testing.T) {
	s := mustNewServerV2(t, &Config{
		RunID:         "test-exec",
		ComponentName: "test-component",
		Outputs: []iospec.Output{{
			Table: "raw.events", Write: &iospec.Write{Mode: "append"},
			Columns: []iospec.Column{{Name: "id", Type: "long"}, {Name: "payload", Type: "variant"}},
		}},
	})
	resp, err := s.GetConfig(context.Background(), &pb.GetConfigRequest{})
	if err != nil {
		t.Fatal(err)
	}
	cols := resp.OutputConfig.Tables[0].Columns
	if len(cols) != 2 || cols[0].Type != "long" || cols[1].Name != "payload" || cols[1].Type != "string" {
		t.Fatalf("GetConfig columns = %v, want long + payload advertised as string", cols)
	}
	if got := s.config.Outputs[0].Columns[1].Type; got != "variant" {
		t.Fatalf("internal declaration mutated to %q, want variant", got)
	}
}
