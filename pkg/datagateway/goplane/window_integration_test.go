//go:build integration

package goplane

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	dgschema "github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// lkAppend creates ns.tbl with windowSchema if needed and commits rows as one
// append: one file per partition tuple.
func lkAppend(t *testing.T, r *lakekeeper.Resolver, p *Plane, ns, tbl string, fields []lakekeeper.PartitionField, rows ...windowRow) []datagateway.WrittenFile {
	t.Helper()
	return lkWrite(t, r, p, ns, tbl, icebergjob.WriteModeAppend, fields, rows...)
}

// lkWrite is lkAppend with a write mode.
func lkWrite(t *testing.T, r *lakekeeper.Resolver, p *Plane, ns, tbl string, mode icebergjob.WriteMode, fields []lakekeeper.PartitionField, rows ...windowRow) []datagateway.WrittenFile {
	t.Helper()
	ctx := context.Background()
	target, err := r.LoadOrCreateForWrite(ctx, ns, tbl, func(context.Context) (*dgschema.Schema, error) {
		return dgschema.NewSchemaFromArrow(windowSchema)
	}, lakekeeper.Layout{PartitionBy: fields})
	if err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("part-win-%d", time.Now().UnixNano())
	w, err := p.OpenTableWriter(ctx, datagateway.WriterSpec{DataPrefix: target.BasePath, FilePrefix: key, Schema: windowSchema,
		Creds: target.VendedCreds, Table: ns + "." + tbl, PartitionSpec: &target.Spec, TableSchema: target.Schema})
	if err != nil {
		t.Fatal(err)
	}
	rec := windowBatch(rows...)
	defer rec.Release()
	if err := w.Write(ctx, rec); err != nil {
		w.Abort()
		t.Fatal(err)
	}
	files, err := w.Close(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var part *icebergjob.PartitionedFiles
	if len(fields) > 0 {
		part = &icebergjob.PartitionedFiles{SpecID: files[0].SpecID}
		for _, f := range files {
			part.Tuples = append(part.Tuples, f.Partition)
		}
	}
	cat, err := r.Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := icebergjob.CommitTableFiles(ctx, cat, catalog.ToIdentifier(ns, tbl), paths(files), part, mode, nil, key); err != nil {
		t.Fatal(err)
	}
	return files
}

// lkAddForeignFile appends one file with Iceberg field ids and a row group per
// element of rowGroups to the unpartitioned ns.tbl.
func lkAddForeignFile(t *testing.T, r *lakekeeper.Resolver, ns, tbl string, rowGroups ...[]windowRow) string {
	t.Helper()
	ctx := context.Background()
	cat, err := r.Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ident := catalog.ToIdentifier(ns, tbl)
	tb, err := cat.LoadTable(ctx, ident)
	if err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("%s/data/foreign-%d.parquet", strings.TrimRight(tb.Location(), "/"), time.Now().UnixNano())
	writeWithFieldIDs(t, tb, path, rowGroups...)
	if _, err := icebergjob.CommitTableFiles(ctx, cat, ident, []string{path}, nil, icebergjob.WriteModeAppend, nil, path); err != nil {
		t.Fatal(err)
	}
	return path
}

// readWindowParts reads ns.tbl through a fresh plane and returns the parts and
// the data files opened.
func readWindowParts(t *testing.T, r *lakekeeper.Resolver, ns, tbl, column string, from time.Time) ([]partSummary, []string) {
	t.Helper()
	p := New(Config{Tables: ResolverTables{Resolver: r}})
	defer p.Close()
	opened := recordOpens(p)
	tr, err := p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: ns, Table: tbl, RawParquet: true,
		Window: &datagateway.ReadWindow{Column: column, From: from}})
	if err != nil {
		t.Fatalf("OpenTableReader: %v", err)
	}
	defer tr.Close()
	return readParts(t, tr), opened()
}

func partPaths(parts []partSummary) []string {
	var raw []string
	for _, p := range parts {
		if p.kind == "raw" {
			raw = append(raw, p.path)
		}
	}
	slices.Sort(raw)
	return raw
}

func TestIntegrationReadWindowPartitioned(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	p := New(Config{})
	defer p.Close()
	const ns, tbl = "gw-window", "by_day"
	var rows []windowRow
	for day := 5; day <= 10; day++ {
		rows = append(rows, windowRow{int64(day * 10), jan(day, 0)}, windowRow{int64(day*10 + 1), jan(day, 23)})
	}
	rows = append(rows, windowRow{999, time.Time{}})
	files := lkAppend(t, r, p, ns, tbl, []lakekeeper.PartitionField{{SourceColumn: "ts", Transform: "day"}}, rows...)
	if len(files) != 7 {
		t.Fatalf("%d files, want one per day and one for null", len(files))
	}
	dayOf := func(day int) string {
		for _, f := range files {
			for _, v := range f.Partition {
				if v != nil && fmt.Sprint(v) == fmt.Sprint(jan(day, 0).Unix()/86400) {
					return f.Path
				}
			}
		}
		t.Fatalf("no file for day %d in %+v", day, files)
		return ""
	}
	want := []string{dayOf(8), dayOf(9), dayOf(10)}
	slices.Sort(want)

	parts, opened := readWindowParts(t, r, ns, tbl, "ts", jan(8, 0))
	if kinds(parts) != "raw,raw,raw" || !slices.Equal(partPaths(parts), want) || !equalIDs(allIDs(parts), []int64{80, 81, 90, 91, 100, 101}) {
		t.Errorf("day cutoff: parts %s ids %v", kinds(parts), allIDs(parts))
	}
	if !slices.Equal(opened, want) {
		t.Errorf("opened %v, want %v", opened, want)
	}

	parts, opened = readWindowParts(t, r, ns, tbl, "ts", jan(8, 12))
	if len(partPaths(parts)) != 2 || slices.Contains(partPaths(parts), dayOf(8)) || !equalIDs(allIDs(parts), []int64{81, 90, 91, 100, 101}) {
		t.Errorf("mid-day cutoff: parts %s ids %v", kinds(parts), allIDs(parts))
	}
	if !slices.Equal(opened, want) {
		t.Errorf("mid-day cutoff opened %v, want %v", opened, want)
	}
}

func TestIntegrationReadWindowUnpartitioned(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	p := New(Config{})
	defer p.Close()
	const ns, tbl = "gw-window", "flat"
	before := lkAppend(t, r, p, ns, tbl, nil, windowRow{1, jan(5, 0)}, windowRow{2, jan(7, 23)})[0].Path
	inside := lkAppend(t, r, p, ns, tbl, nil, windowRow{3, jan(8, 0)}, windowRow{4, jan(9, 0)})[0].Path
	lkAppend(t, r, p, ns, tbl, nil, windowRow{5, jan(7, 23)}, windowRow{6, jan(8, 0)}, windowRow{7, jan(8, 1)})
	lkAppend(t, r, p, ns, tbl, nil, windowRow{8, jan(9, 0)}, windowRow{9, time.Time{}})
	foreign := lkAddForeignFile(t, r, ns, tbl, []windowRow{{10, time.Time{}}, {11, jan(9, 0)}})
	want := []int64{3, 4, 6, 7, 8, 11}

	for _, column := range windowColumns {
		parts, opened := readWindowParts(t, r, ns, tbl, column, jan(8, 0))
		if !slices.Equal(partPaths(parts), []string{inside}) || !equalIDs(allIDs(parts), want) {
			t.Errorf("%s: parts %s ids %v, want ids %v and only %s raw", column, kinds(parts), allIDs(parts), want, inside)
		}
		if len(opened) != 4 || !slices.Contains(opened, foreign) || slices.Contains(opened, before) {
			t.Errorf("%s: opened %v, want every file but %s", column, opened, before)
		}
	}

	// The same through a server, whose HTTP endpoint is what sql-transform
	// reads: raw and decoded chunks, cutoff from the run's trigger time.
	in := iospec.Input{Table: ns + "." + tbl, Read: &iospec.Read{Mode: iospec.ReadModeWindow, Column: "ts", Last: "2d"}}
	srv, _ := startReadServer(t, fx, "0123456789abcdef-server-window", in, iospec.Output{Bucket: ns})
	got := map[int64]int{}
	for _, id := range want {
		got[id] = 1
	}
	if ids := serverReadIDs(t, srv, ns, tbl); fmt.Sprint(ids) != fmt.Sprint(got) {
		t.Errorf("read over HTTP = %v, want %v", ids, got)
	}

	in.Read.Column = "id"
	srv, _ = startReadServer(t, fx, "0123456789abcdef-server-window-bad", in, iospec.Output{Bucket: ns})
	_, err := srv.OpenReader(context.Background(), &pb.OpenReaderRequest{Bucket: ns, Table: tbl, OutputFormat: pb.DataFormat_FORMAT_PARQUET})
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), `column "id" has type long`) {
		t.Errorf("window on a long column: err = %v, want InvalidArgument naming the column and its type", err)
	}
}
