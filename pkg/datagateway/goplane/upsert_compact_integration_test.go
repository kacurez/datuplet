//go:build integration

package goplane

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// A compaction and an upsert of a gateway that commit at the same time, in
// both orders: the later one gets the 409 of Lakekeeper.
func TestIntegrationCompactRacesUpsert(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			ctx := context.Background()
			u := newUpsertHarness(t, version)
			cat, err := u.r.Catalog(ctx)
			u.must(err)
			compact := func(cat catalog.Catalog, tbl string) *icebergjob.CompactResult {
				t.Helper()
				res, err := icebergjob.CompactTable(ctx, cat, catalog.ToIdentifier(u.ns, tbl), icebergjob.CompactOpts{}, nil, uuid.NewString())
				u.must(err)
				return res
			}
			pending := func(step string, none bool) {
				t.Helper()
				for _, tbl := range upsertTables {
					if _, _, n := liveFiles(t, loadLK(t, u.r, u.ns, tbl)); none != (n == 0) {
						t.Errorf("%s: %s has %d pending deletes", step, tbl, n)
					}
				}
			}
			last := u.newRun()
			next := func() uuid.UUID { last = u.newRun(last); return last }
			upsert := func(name string, ids ...int64) {
				t.Helper()
				srv := u.boot(next(), stopPoint{})
				u.write(srv, name, ids...)
				u.commit(srv)
				u.wrote(name, ids...)
			}
			upsert("one", 1, 2, 3, 4, 5, 6)
			upsert("two", 1, 2)

			// The upsert commits first: what it deletes is in rewritten files.
			for i, tbl := range upsertTables {
				hook := &commitHook{Catalog: cat, forward: true, before: func() { upsert(fmt.Sprint("three ", i), 2, 3, int64(10+i)) }}
				if res := compact(hook, tbl); res.Status != icebergjob.CompactSuperseded || !strings.Contains(res.Reason, "delete file") || hook.commits != 1 {
					t.Fatalf("%s: %+v after %d commits", tbl, res, hook.commits)
				}
				u.check("upsert first", "overwrite")
			}
			pending("upsert first", false)

			// The compaction commits first, after the upsert was planned.
			srv := u.boot(next(), stopPoint{})
			u.write(srv, "four", 3, 4, 20)
			release := u.gate.keep(2)
			defer release()
			done := make(chan string, 1)
			go func() {
				resp, err := srv.Commit(ctx, &pb.CommitRequest{})
				done <- fmt.Sprintf("%+v, %v", resp, err)
			}()
			u.gate.wait(t, 2)
			for _, tbl := range upsertTables {
				if res := compact(cat, tbl); res.Status != icebergjob.CompactCompacted {
					t.Fatalf("%s: %+v", tbl, res)
				}
			}
			pending("compacted", true)
			release()
			if got := <-done; !strings.Contains(got, "success:true") {
				t.Fatalf("Commit = %s", got)
			}
			u.wrote("four", 3, 4, 20)
			u.check("compaction first", "overwrite")
			pending("compaction first", false)

			for _, tbl := range upsertTables {
				if res := compact(cat, tbl); res.Status != icebergjob.CompactCompacted {
					t.Fatalf("%s: %+v", tbl, res)
				}
			}
			u.check("compacted at last", "replace")
			pending("compacted at last", true)
		})
	}
}
