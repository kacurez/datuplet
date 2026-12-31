//go:build integration

package goplane

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/datagateway"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// Gateways that have room for few deleted keys, but may have more pending ones,
// commit no more than they can read, of keys longer than a digest too.
func TestIntegrationUpsertsStayReadable(t *testing.T) {
	ctx := context.Background()
	t.Setenv("DATUPLET_GATEWAY_DELETED_KEY_BYTES", fmt.Sprint(1<<20))
	const most = (1 << 20) / icebergjob.DeletedKeyBytes
	fx := sharedFixture(t)
	ns := "upl-" + uuid.NewString()[:8]
	upsert := func(from, n, day int) error {
		t.Helper()
		srv := startConfiguredServer(t, fx, datagateway.Config{RunID: uuid.NewString(),
			Outputs: []iospec.Output{{Table: ns + ".t", Write: &iospec.Write{Mode: "upsert", Key: []string{"name"}}}}})
		var rows []partitionEvent
		for i := from; i < from+n; i++ {
			rows = append(rows, partitionEvent{int64(i), fmt.Sprintf("%0100d", i), day})
		}
		uploadThroughServer(t, srv, "t", partitionBatch(rows))
		_, err := srv.Commit(ctx, &pb.CommitRequest{})
		return err
	}
	r := resolver(t, fx)
	read := func(want int) {
		t.Helper()
		p := New(Config{Tables: ResolverTables{Resolver: r}, DeletedKeyBytes: datagateway.DeletedKeyBudget()})
		defer p.Close()
		tr, err := p.OpenTableReader(ctx, datagateway.ReaderSpec{Namespace: ns, Table: "t"})
		if err != nil {
			t.Fatal(err)
		}
		defer tr.Close()
		rows := 0
		for _, part := range readParts(t, tr) {
			rows += int(part.rows)
		}
		if rows != want {
			t.Errorf("%d rows, want %d", rows, want)
		}
	}
	const first = most / 2
	for _, step := range []struct{ from, n int }{{0, most}, {0, first}, {first, most - first}} {
		if err := upsert(step.from, step.n, 1); err != nil {
			t.Fatalf("%+v: %v", step, err)
		}
	}
	read(most)
	if err := upsert(0, 1, 2); err == nil || !strings.Contains(err.Error(), "DATUPLET_GATEWAY_DELETED_KEY_BYTES") || !strings.Contains(err.Error(), "compact the table") {
		t.Fatalf("one key more: %v", err)
	}
	if err := upsert(0, most+1, 2); err == nil || !strings.Contains(err.Error(), "split the rows") {
		t.Fatalf("more keys than can ever be read: %v", err)
	}
	cat, err := r.Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := icebergjob.CompactTable(ctx, cat, catalog.ToIdentifier(ns, "t"), icebergjob.CompactOpts{}, nil, "compact"); err != nil || res.Status != icebergjob.CompactCompacted {
		t.Fatalf("CompactTable = %+v, %v", res, err)
	}
	if err := upsert(0, 1, 2); err != nil {
		t.Fatalf("after the compaction: %v", err)
	}
	read(most)
}
