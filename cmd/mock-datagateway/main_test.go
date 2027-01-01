package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// strField builds an all-String Nullable:true field — the sink's contract.
func strField(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.BinaryTypes.String, Nullable: true}
}

// buildIPCStream encodes one self-contained Arrow IPC stream (schema +
// one record batch + EOS) — the shape a real Writer.Write POST body always
// has. rows may be nil/empty to produce a valid, self-contained,
// ZERO-ROW record batch (distinct from buildEmptyIPCStream's zero-BATCH
// stream). Each row must supply exactly len(fields) values (nil = null).
func buildIPCStream(t *testing.T, fields []arrow.Field, rows [][]*string) []byte {
	t.Helper()
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	for _, row := range rows {
		for i, v := range row {
			sb := b.Field(i).(*array.StringBuilder)
			if v == nil {
				sb.AppendNull()
			} else {
				sb.Append(*v)
			}
		}
	}
	rec := b.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	if err := w.Write(rec); err != nil {
		t.Fatalf("ipc write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("ipc close: %v", err)
	}
	return buf.Bytes()
}

// buildEmptyIPCStream encodes a schema-only IPC stream with NO record
// batches at all (schema message + EOS, no Write call) — the degenerate
// "zero-row stream" case, distinct from a record batch that itself has zero
// rows (see buildIPCStream with nil rows).
func buildEmptyIPCStream(t *testing.T, fields []arrow.Field) []byte {
	t.Helper()
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(fields, nil)
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	if err := w.Close(); err != nil {
		t.Fatalf("ipc close: %v", err)
	}
	return buf.Bytes()
}

// buildMixedTypeStream encodes a valid, self-contained IPC stream with one
// column of each type in the sink type vocabulary (dgarrow.ArrowTypeFor:
// Int64, Float64, Boolean, String — the mix an InferringSink can legitimately
// produce across different columns of the same schema), all Nullable:true.
func buildMixedTypeStream(t *testing.T) []byte {
	t.Helper()
	mem := memory.NewGoAllocator()
	fields := []arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "amount", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "active", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(1)
	b.Field(1).(*array.Float64Builder).Append(1.5)
	b.Field(2).(*array.BooleanBuilder).Append(true)
	b.Field(3).(*array.StringBuilder).Append("a")
	rec := b.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	if err := w.Write(rec); err != nil {
		t.Fatalf("ipc write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("ipc close: %v", err)
	}
	return buf.Bytes()
}

// buildOutOfVocabStream encodes a valid, self-contained IPC stream whose one
// column is Timestamp — a real Arrow type, but OUTSIDE the sink type
// vocabulary (dgarrow.ArrowTypeFor only ever resolves to Int64/Float64/
// Boolean/String) — must still be rejected by validateSchema.
func buildOutOfVocabStream(t *testing.T) []byte {
	t.Helper()
	mem := memory.NewGoAllocator()
	fields := []arrow.Field{{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_ns, Nullable: true}}
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	b.Field(0).(*array.TimestampBuilder).Append(0)
	rec := b.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	if err := w.Write(rec); err != nil {
		t.Fatalf("ipc write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("ipc close: %v", err)
	}
	return buf.Bytes()
}

// buildNonNullableTypedStream encodes a valid, self-contained IPC stream
// with one Int64 column that is Nullable:false — an in-vocabulary TYPE but
// still a nullability violation, proving the Nullable:true requirement holds
// across the whole vocabulary, not just utf8.
func buildNonNullableTypedStream(t *testing.T) []byte {
	t.Helper()
	mem := memory.NewGoAllocator()
	fields := []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false}}
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(1)
	rec := b.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	if err := w.Write(rec); err != nil {
		t.Fatalf("ipc write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("ipc close: %v", err)
	}
	return buf.Bytes()
}

func strp(s string) *string { return &s }

// newTestGateway returns a mockGateway with one pre-opened writer "w1", as
// OpenWriter would leave it — ingest() is only ever called for a writer ID
// already present in the map in the real flow.
func newTestGateway() *mockGateway {
	return &mockGateway{writers: map[string]*writerState{"w1": {bucket: "raw", table: "t"}}}
}

// intField/floatField/boolField build Nullable:true fields of their
// respective type — the numeric/boolean counterparts of strField, for
// declared-columns-mapping tests that need a mix of types.
func intField(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64, Nullable: true}
}

// int32Field builds the Arrow type a DECLARED `int` column emits (Iceberg's
// 32-bit int). Inference never produces this — only WithTypedColumns does.
func int32Field(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int32, Nullable: true}
}
func floatField(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float64, Nullable: true}
}
func boolField(name string) arrow.Field {
	return arrow.Field{Name: name, Type: arrow.FixedWidthTypes.Boolean, Nullable: true}
}

// buildSchemaOnlyStream encodes a valid, self-contained, ONE-ROW IPC stream
// for exactly the given fields, with a trivial placeholder value per column
// (zero/false/empty-string). The declared-columns-mapping tests below only
// care about the SCHEMA (names, types, order) validateAgainstMapping
// checks, never the row values.
func buildSchemaOnlyStream(t *testing.T, fields []arrow.Field) []byte {
	t.Helper()
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	for i, f := range fields {
		switch f.Type.ID() {
		case arrow.INT32:
			b.Field(i).(*array.Int32Builder).Append(0)
		case arrow.INT64:
			b.Field(i).(*array.Int64Builder).Append(0)
		case arrow.FLOAT64:
			b.Field(i).(*array.Float64Builder).Append(0)
		case arrow.BOOL:
			b.Field(i).(*array.BooleanBuilder).Append(false)
		case arrow.STRING:
			b.Field(i).(*array.StringBuilder).Append("")
		default:
			t.Fatalf("buildSchemaOnlyStream: unsupported field type %s", f.Type)
		}
	}
	rec := b.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	if err := w.Write(rec); err != nil {
		t.Fatalf("ipc write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("ipc close: %v", err)
	}
	return buf.Bytes()
}

// mappingCols builds a []*pb.ColumnConfig from (name, type) pairs, in order
// — a compact literal for declared-columns-mapping test tables.
func mappingCols(pairs ...[2]string) []*pb.ColumnConfig {
	cols := make([]*pb.ColumnConfig, len(pairs))
	for i, p := range pairs {
		cols[i] = &pb.ColumnConfig{Name: p[0], Type: p[1]}
	}
	return cols
}

// newTestGatewayWithMapping returns a mockGateway with one pre-opened writer
// "w1" against table, and a declared output_columns mapping for that same
// table — the shape GetConfig/OpenWriter would leave it in when the config
// carries output_columns (see main()).
func newTestGatewayWithMapping(table string, mapping []*pb.ColumnConfig) *mockGateway {
	return &mockGateway{
		writers:      map[string]*writerState{"w1": {bucket: "raw", table: table}},
		outputTables: []*pb.TableOutputConfig{{Name: table, Columns: mapping}},
	}
}

// TestIngest_DeclaredColumnsMapping is finding I1's teeth: the mock now
// consults a declared output_columns mapping (when one is configured for
// the writer's table) and rejects any emitted schema that doesn't match it
// EXACTLY — names, types, and order. Before this test existed, a broken
// extractor emitting the wrong schema for a declared table passed the local
// rig silently (the mapping was served via GetConfig but never checked at
// ingest time).
func TestIngest_DeclaredColumnsMapping(t *testing.T) {
	declared := mappingCols([2]string{"id", "long"}, [2]string{"userId", "long"}, [2]string{"title", "string"})

	tests := []struct {
		name    string
		fields  []arrow.Field
		wantErr string // substring expected in the error; empty = expect success
	}{
		{
			name:   "matches declared schema exactly",
			fields: []arrow.Field{intField("id"), intField("userId"), strField("title")},
		},
		{
			name:    "wrong name",
			fields:  []arrow.Field{intField("id"), intField("userId"), strField("headline")},
			wantErr: `column 2 is "headline", want "title"`,
		},
		{
			name:    "wrong type",
			fields:  []arrow.Field{intField("id"), floatField("userId"), strField("title")},
			wantErr: `column "userId" is float64, want int64 (declared type "long")`,
		},
		{
			name:    "wrong order",
			fields:  []arrow.Field{intField("userId"), intField("id"), strField("title")},
			wantErr: `column 0 is "userId", want "id"`,
		},
		{
			name:    "extra column",
			fields:  []arrow.Field{intField("id"), intField("userId"), strField("title"), strField("body")},
			wantErr: "4 columns, want 3",
		},
		{
			name:    "missing column",
			fields:  []arrow.Field{intField("id"), intField("userId")},
			wantErr: "2 columns, want 3",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := newTestGatewayWithMapping("posts", declared)
			data := buildSchemaOnlyStream(t, tc.fields)
			_, err := g.ingest("w1", data)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ingest() unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("ingest() = nil error, want a declared-columns schema violation")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ingest() error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

// TestIngest_DeclaredIntIs32Bit proves the mock holds `int` and `long` to
// DIFFERENT Arrow widths, so the local rig catches a component that emits the
// wrong one. Before int/long were split these were interchangeable, meaning a
// component emitting int64 for a declared `int` column would have passed here
// and only failed on the real cluster at commit time.
func TestIngest_DeclaredIntIs32Bit(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		emitted  arrow.Field
		wantErr  string
	}{
		{"declared int, emits int32", "int", int32Field("id"), ""},
		{"declared long, emits int64", "long", intField("id"), ""},
		{"declared int but emits int64 is rejected", "int", intField("id"),
			`column "id" is int64, want int32 (declared type "int")`},
		{"declared long but emits int32 is rejected", "long", int32Field("id"),
			`column "id" is int32, want int64 (declared type "long")`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := newTestGatewayWithMapping("posts", mappingCols([2]string{"id", tc.declared}))
			_, err := g.ingest("w1", buildSchemaOnlyStream(t, []arrow.Field{tc.emitted}))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ingest() unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ingest() = nil error, want a width mismatch for declared %q", tc.declared)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ingest() error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

// TestIngest_DeclaredColumnsMapping_OverridesExpectCols proves the stated
// precedence: when BOTH a declared output_columns mapping and a `fields`
// projection (g.expectCols) apply to the same table, the mapping governs
// and expectCols is not consulted at all. expectCols here names completely
// different columns than the mapping — if expectCols were still checked,
// this would fail; it must not.
func TestIngest_DeclaredColumnsMapping_OverridesExpectCols(t *testing.T) {
	g := newTestGatewayWithMapping("posts", mappingCols([2]string{"id", "long"}, [2]string{"userId", "long"}, [2]string{"title", "string"}))
	g.expectCols = []string{"totally", "different", "names"}

	data := buildSchemaOnlyStream(t, []arrow.Field{intField("id"), intField("userId"), strField("title")})
	if _, err := g.ingest("w1", data); err != nil {
		t.Fatalf("declared mapping should govern over expectCols, got error: %v", err)
	}
}

func TestIngest_Validation(t *testing.T) {
	tests := []struct {
		name    string
		payload func(t *testing.T) []byte
		wantErr string // substring expected in the error; empty = expect success
	}{
		{
			name: "valid single stream",
			payload: func(t *testing.T) []byte {
				return buildIPCStream(t, []arrow.Field{strField("id"), strField("name")},
					[][]*string{{strp("1"), strp("a")}, {strp("2"), strp("b")}})
			},
		},
		{
			// C1: concatenating two valid IPC streams into one POST body is
			// exactly the defect this whole mock exists to catch (see the
			// gen-big-pipeline write-benchmark regression documented in
			// sdk/go/client.go's OpenWriterToBucket).
			name: "concatenated streams",
			payload: func(t *testing.T) []byte {
				one := buildIPCStream(t, []arrow.Field{strField("id")}, [][]*string{{strp("1")}})
				two := buildIPCStream(t, []arrow.Field{strField("id")}, [][]*string{{strp("2")}})
				return append(append([]byte{}, one...), two...)
			},
			wantErr: "trailing",
		},
		{
			name: "valid stream followed by garbage",
			payload: func(t *testing.T) []byte {
				one := buildIPCStream(t, []arrow.Field{strField("id")}, [][]*string{{strp("1")}})
				return append(append([]byte{}, one...), []byte("not-arrow-garbage")...)
			},
			wantErr: "trailing",
		},
		{
			name: "zero-row stream (no record batches)",
			payload: func(t *testing.T) []byte {
				return buildEmptyIPCStream(t, []arrow.Field{strField("id")})
			},
			wantErr: "zero rows",
		},
		{
			name: "zero-row batch",
			payload: func(t *testing.T) []byte {
				return buildIPCStream(t, []arrow.Field{strField("id")}, nil)
			},
			wantErr: "zero rows",
		},
		{
			// Relaxed validateSchema (this change): the sink type vocabulary
			// is no longer utf8-only — InferringSink can legitimately emit
			// Int64/Float64/Boolean columns alongside String ones.
			name: "typed schema (int64/float64/bool/utf8 mix) accepted",
			payload: func(t *testing.T) []byte {
				return buildMixedTypeStream(t)
			},
		},
		{
			name: "type outside vocabulary (timestamp) rejected",
			payload: func(t *testing.T) []byte {
				return buildOutOfVocabStream(t)
			},
			wantErr: "want one of utf8/int32/int64/float64/bool",
		},
		{
			name: "non-nullable utf8 column rejected",
			payload: func(t *testing.T) []byte {
				fields := []arrow.Field{{Name: "id", Type: arrow.BinaryTypes.String, Nullable: false}}
				return buildIPCStream(t, fields, [][]*string{{strp("1")}})
			},
			wantErr: "nullable",
		},
		{
			// Nullable:true is required across the WHOLE vocabulary, not
			// just utf8 — an in-vocabulary type is not by itself a pass.
			name: "non-nullable int64 column rejected",
			payload: func(t *testing.T) []byte {
				return buildNonNullableTypedStream(t)
			},
			wantErr: "nullable",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := newTestGateway()
			data := tc.payload(t)
			rows, err := g.ingest("w1", data)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("ingest() unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("ingest() = (%d, nil), want error containing %q", rows, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ingest() error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

// TestIngest_SchemaDriftAcrossWrites: a writer's first payload locks the
// schema; a later payload on the SAME writer with a different column set
// must be rejected even though each payload is individually valid
// (all-String, all-Nullable) — this is the no-`fields`-projection case
// (expectCols empty) where only the drift lock, not validateSchema's
// column-name check, can catch the change.
func TestIngest_SchemaDriftAcrossWrites(t *testing.T) {
	g := newTestGateway()

	first := buildIPCStream(t, []arrow.Field{strField("id"), strField("name")},
		[][]*string{{strp("1"), strp("a")}})
	if _, err := g.ingest("w1", first); err != nil {
		t.Fatalf("first ingest: unexpected error: %v", err)
	}

	second := buildIPCStream(t, []arrow.Field{strField("id"), strField("other")},
		[][]*string{{strp("2"), strp("z")}})
	_, err := g.ingest("w1", second)
	if err == nil {
		t.Fatal("second ingest: expected schema-drift error, got nil")
	}
	if !strings.Contains(err.Error(), "drift") {
		t.Fatalf("second ingest: error = %q, want substring %q", err.Error(), "drift")
	}
}

// The mock resolves table names as the gateway does: an undeclared bucket is
// refused, a bare or qualified name reaches the declared table.
func TestOpenWriter_ResolvesDeclaredOutputs(t *testing.T) {
	g := &mockGateway{
		bucket:       "raw",
		writers:      map[string]*writerState{},
		outputTables: []*pb.TableOutputConfig{{Name: "posts", Bucket: "raw"}},
	}
	for _, name := range []string{"posts", "raw.posts", "other"} {
		resp, err := g.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: name})
		if err != nil {
			t.Fatalf("OpenWriter(%s): %v", name, err)
		}
		if want := strings.TrimPrefix(name, "raw."); resp.Bucket != "raw" || resp.Table != want {
			t.Errorf("OpenWriter(%s) = %s.%s, want raw.%s", name, resp.Bucket, resp.Table, want)
		}
	}
	if _, err := g.OpenWriter(context.Background(), &pb.OpenWriterRequest{Bucket: "mart", Table: "posts"}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("OpenWriter(mart.posts) = %v, want PermissionDenied", err)
	}
}

// Like the gateway, the mock commits nothing while a writer is open.
func TestCommit_RefusesUnclosedWriter(t *testing.T) {
	g := newTestGateway()
	g.protocol = memproto.New().Session("run", "c", false)
	ctx := context.Background()
	if err := g.begin(ctx); err != nil {
		t.Fatal(err)
	}
	g.writers["w1"] = &writerState{bucket: "raw", table: "t"}
	if resp, err := g.Commit(ctx, &pb.CommitRequest{}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Commit with an open writer = %+v, %v; want FailedPrecondition", resp, err)
	}
	if _, err := g.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: "w1"}); err != nil {
		t.Fatal(err)
	}
	if resp, err := g.Commit(ctx, &pb.CommitRequest{}); err != nil || !resp.Success {
		t.Errorf("Commit = %+v, %v", resp, err)
	}
}

// A state set before Commit is in the file, and a later process starts from it.
func TestStateFile(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/state.json"
	start := func() *mockGateway {
		store := memproto.New()
		if err := loadStateFile(store, path); err != nil {
			t.Fatal(err)
		}
		g := &mockGateway{protocol: store.Session("local-mock", mockComponent, false), stateFile: path}
		if _, err := g.GetConfig(ctx, &pb.GetConfigRequest{}); err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := start()
	if _, err := g.SetState(ctx, &pb.SetStateRequest{Key: "cursor", Value: []byte(`5`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Commit(ctx, &pb.CommitRequest{}); err != nil {
		t.Fatal(err)
	}
	resp, err := start().GetState(ctx, &pb.GetStateRequest{})
	if err != nil || string(resp.State) != `{"cursor":5}` {
		t.Errorf("state of the next process = %s, %v", resp.GetState(), err)
	}
}

// As in the real gateway, a refused SetState fails the Commit, also when a later
// one succeeds. The next attempt starts clean.
func TestCommit_RefusesAfterRefusedState(t *testing.T) {
	ctx := context.Background()
	store := memproto.New()
	g := &mockGateway{protocol: store.Session("local-mock", mockComponent, false)}
	begin := func() {
		t.Helper()
		if _, err := g.GetConfig(ctx, &pb.GetConfigRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	set := func(value string) error {
		_, err := g.SetState(ctx, &pb.SetStateRequest{Key: "cursor", Value: []byte(value)})
		return err
	}
	begin()
	if err := set(`{`); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("SetState = %v", err)
	}
	if err := set(`5`); err != nil {
		t.Fatal(err)
	}
	if resp, err := g.Commit(ctx, &pb.CommitRequest{}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "SetState was refused") {
		t.Errorf("Commit = %+v, %v; want FailedPrecondition", resp, err)
	}
	if got := string(store.State(mockComponent)); got != `{}` {
		t.Errorf("stored = %s", got)
	}
	begin()
	if err := set(`5`); err != nil {
		t.Fatal(err)
	}
	if resp, err := g.Commit(ctx, &pb.CommitRequest{}); err != nil || !resp.Success {
		t.Errorf("Commit = %+v, %v", resp, err)
	}
}
