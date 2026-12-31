package datagateway

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// When a component writes a table that isn't declared in its outputs, the
// old message was "bucket is required (…)", which sent operators looking for a
// missing bucket when the actual fault was a table-name drift between the
// component config and its outputs. The error must name the undeclared
// table AND the declared ones so the diff is obvious.
//
// With no outputs at all the message says that none are declared.
func TestOpenWriter_UnresolvableBucket_ErrorMessage(t *testing.T) {
	tests := []struct {
		name    string
		tables  []iospec.Output
		table   string
		want    []string
		notWant []string
	}{
		{
			name: "undeclared table names the declared tables (gbif typo incident)",
			tables: []iospec.Output{
				{Table: "raw.gbif_occurrences_sk2"},
				{Table: "raw.other_table"},
			},
			table: "gbif_occurrences_sk", // note: no trailing "2"
			want: []string{
				"gbif_occurrences_sk",  // the table that was asked for
				"is not declared",      // the actual diagnosis
				"gbif_occurrences_sk2", // the declared names, so the typo is visible
				"other_table",
				"- table: <bucket>.gbif_occurrences_sk`", // the remedy
			},
			// The old misleading phrasing must be gone.
			notWant: []string{"bucket is required"},
		},
		{
			name:  "no outputs",
			table: "orders",
			want:  []string{"orders", "is not declared", "declared: none"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := &ServerV2{
				// Deliberate: no bucket output, so resolution must fail.
				config:  &Config{RunID: "r", Outputs: tc.tables},
				writers: make(map[string]*writerState),
			}

			_, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: tc.table})
			if err == nil {
				t.Fatal("OpenWriter with no resolvable bucket: got nil error, want failure")
			}
			msg := err.Error()
			for _, want := range tc.want {
				if !strings.Contains(msg, want) {
					t.Errorf("error message missing %q\ngot: %s", want, msg)
				}
			}
			for _, bad := range tc.notWant {
				if strings.Contains(msg, bad) {
					t.Errorf("error message must not contain %q\ngot: %s", bad, msg)
				}
			}
		})
	}
}

// The gateway serves only declared tables: a refused open reaches neither the
// data plane nor the catalog.
func TestOpenRejectsUndeclaredTables(t *testing.T) {
	ctx := context.Background()
	s, p := newWriteTestServer(t, &Config{
		Inputs:  []iospec.Input{{Table: "raw.orders"}, {Bucket: "ref"}},
		Outputs: []iospec.Output{{Table: "mart.daily"}, {Bucket: "tmp"}},
	})
	sch, _ := fakeTestBatch(t)
	for _, tbl := range []string{"orders", "users"} {
		p.setTable("raw", tbl, sch)
	}
	p.setTable("ref", "any", sch)
	fr := &fakeResolver{}
	s.lakekeeperResolver = fr

	for _, tc := range []struct {
		bucket, table string
		reads, writes bool
	}{
		{"raw", "orders", true, false},
		{"raw", "users", false, false},
		{"ref", "any", true, false},
		{"mart", "daily", false, true},
		{"mart", "weekly", false, false},
		{"tmp", "any", false, true},
		{"other", "orders", false, false},
	} {
		check := func(op string, allowed bool, err error) {
			t.Helper()
			name := tc.bucket + "." + tc.table
			if allowed && err != nil {
				t.Errorf("%s %s: %v", op, name, err)
			}
			if !allowed && (status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "is not declared in "+op+"s")) {
				t.Errorf("%s %s: err = %v, want PermissionDenied naming the table", op, name, err)
			}
		}
		_, err := s.OpenReader(ctx, &pb.OpenReaderRequest{Bucket: tc.bucket, Table: tc.table, OutputFormat: pb.DataFormat_FORMAT_PARQUET})
		check("input", tc.reads, err)
		calls := fr.calls
		_, err = s.OpenWriter(ctx, &pb.OpenWriterRequest{Bucket: tc.bucket, Table: tc.table, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
		check("output", tc.writes, err)
		if !tc.writes && fr.calls != calls {
			t.Errorf("refused write of %s.%s reached the catalog", tc.bucket, tc.table)
		}
	}
	if n := len(p.readers()); n != 2 {
		t.Errorf("data plane opened %d readers, want 2", n)
	}
}

// The component gets the aliases in GetConfig and opens tables by them; the
// reply names the physical table. The bare table name reaches
// neither aliased entry.
func TestOpenByAlias(t *testing.T) {
	ctx := context.Background()
	s, p := newWriteTestServer(t, &Config{
		Inputs:  []iospec.Input{{Table: "eu.orders", Alias: "eu_orders"}, {Table: "us.orders", Alias: "us_orders"}},
		Outputs: []iospec.Output{{Table: "mart.orders", Alias: "all_orders", Write: &iospec.Write{Mode: "append"}}, {Bucket: "tmp"}},
	})
	sch, _ := fakeTestBatch(t)
	p.setTable("eu", "orders", sch)
	p.setTable("us", "orders", sch)
	cfg, err := s.GetConfig(ctx, &pb.GetConfigRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"eu", "us"} {
		in := cfg.InputTables[i]
		if in.Alias != want+"_orders" {
			t.Fatalf("input %d alias = %q", i, in.Alias)
		}
		open, err := s.OpenReader(ctx, &pb.OpenReaderRequest{Table: in.Alias, OutputFormat: pb.DataFormat_FORMAT_PARQUET})
		if err != nil {
			t.Fatal(err)
		}
		if open.Bucket != want || open.Table != "orders" {
			t.Errorf("%s opened %s.%s, want %s.orders", in.Alias, open.Bucket, open.Table, want)
		}
	}
	if _, err := s.OpenReader(ctx, &pb.OpenReaderRequest{Table: "orders", OutputFormat: pb.DataFormat_FORMAT_PARQUET}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("read by bare table name: err = %v, want PermissionDenied", err)
	}

	alias := cfg.OutputConfig.Tables[0].Alias
	open, err := s.OpenWriter(ctx, &pb.OpenWriterRequest{Table: alias, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
	if err != nil {
		t.Fatal(err)
	}
	if alias != "all_orders" || open.Bucket != "mart" || open.Table != "orders" {
		t.Errorf("%s opened %s.%s, want mart.orders", alias, open.Bucket, open.Table)
	}
	if got := commitMode(s.writers[open.WriterId].output); got != icebergjob.WriteModeAppend {
		t.Errorf("commit mode = %s, want the entry's append", got)
	}
}

// A bare table name never reaches an entry that goes by an alias: orders is a
// table of the bucket entry and takes its append, not a replace of mart.orders.
func TestOpenWriterBareNameSkipsAliasedTable(t *testing.T) {
	for name, want := range map[string]struct {
		bucket string
		mode   icebergjob.WriteMode
	}{
		"orders":      {"raw", icebergjob.WriteModeAppend},
		"published":   {"mart", icebergjob.WriteModeFullLoad},
		"mart.orders": {"mart", icebergjob.WriteModeFullLoad},
	} {
		s, _ := newWriteTestServer(t, &Config{
			Outputs: []iospec.Output{{Table: "mart.orders", Alias: "published"}, {Bucket: "raw", Write: &iospec.Write{Mode: "append"}}},
		})
		open, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: name, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := commitMode(s.writers[open.WriterId].output); open.Bucket != want.bucket || open.Table != "orders" || got != want.mode {
			t.Errorf("%s opened %s.%s in mode %s, want %s.orders in mode %s", name, open.Bucket, open.Table, got, want.bucket, want.mode)
		}
	}
}

// A bucket entry takes only valid table names; a refused open reaches neither
// the data plane nor the catalog.
func TestOpenRejectsInvalidTableNames(t *testing.T) {
	ctx := context.Background()
	s, p := newWriteTestServer(t, &Config{Inputs: []iospec.Input{{Bucket: "raw"}}, Outputs: []iospec.Output{{Bucket: "raw"}}})
	fr := &fakeResolver{}
	s.lakekeeperResolver = fr
	for _, table := range []string{"a.b", "Orders", "a/b", "..", "", strings.Repeat("a", 129)} {
		if _, err := s.OpenReader(ctx, &pb.OpenReaderRequest{Bucket: "raw", Table: table, OutputFormat: pb.DataFormat_FORMAT_PARQUET}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("read %q: err = %v, want InvalidArgument", table, err)
		}
		if _, err := s.OpenWriter(ctx, &pb.OpenWriterRequest{Bucket: "raw", Table: table, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("write %q: err = %v, want InvalidArgument", table, err)
		}
	}
	if n := len(p.readers()); n != 0 || fr.calls != 0 {
		t.Errorf("refused opens made %d readers and %d catalog calls", n, fr.calls)
	}
}
