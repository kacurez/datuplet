//go:build integration

package goplane

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	dgschema "github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func (u *upsertHarness) use(strategy string) {
	for i, out := range u.outputs {
		w := *out.Write
		w.Strategy = strategy
		u.outputs[i].Write = &w
	}
}

func (u *upsertHarness) deleteFiles(step string, none bool) {
	u.t.Helper()
	for _, tbl := range upsertTables {
		if _, deletes, _ := liveFiles(u.t, loadLK(u.t, u.r, u.ns, tbl)); none != (len(deletes) == 0) {
			u.t.Errorf("%s: %s has the delete files %v", step, tbl, deletes)
		}
	}
}

// TestIntegrationCopyOnWrite: upserts by rewriting files leave no deletes and
// the latest row per key, also among upserts by equality deletes, after commits
// of others, and when a later gateway makes the commit.
func TestIntegrationCopyOnWrite(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			ctx := context.Background()
			u := newUpsertHarness(t, version)
			u.use(iospec.StrategyCopyOnWrite)
			cat, err := u.r.Catalog(ctx)
			u.must(err)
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
			u.check("into empty tables", "append")
			old := loadLK(t, u.r, u.ns, "flat").CurrentSnapshot().SnapshotID
			upsert("two", 2, 3, 7, 8)
			u.check("over rows", "overwrite")
			u.deleteFiles("over rows", true)
			pinned, err := u.p.PinTable(ctx, u.ns, "flat")
			u.must(err)
			if unusable, err := pinned.CheckIncrement(ctx, old); unusable == nil || err != nil {
				t.Errorf("read.mode new since before the rewrite: %v, %v; want it refused", unusable, err)
			}

			u.use(iospec.StrategyEqualityDelete)
			upsert("three", 1, 2, 9)
			u.deleteFiles("equality deletes", false)
			u.use(iospec.StrategyCopyOnWrite)
			upsert("four", 2, 4, 5)
			u.check("over equality deletes", "overwrite")

			// Others commit between the plan of the rewrite and its commit.
			for _, other := range []struct {
				name string
				do   func()
			}{
				{"append", func() { u.foreignAppend("foreign", 9, 10) }},
				{"compaction", func() {
					for _, tbl := range upsertTables {
						res, err := icebergjob.CompactTable(ctx, cat, catalog.ToIdentifier(u.ns, tbl), icebergjob.CompactOpts{MinInputFiles: 2}, nil, uuid.NewString())
						if err != nil || res.Status != icebergjob.CompactCompacted {
							t.Fatalf("%s: %+v, %v", tbl, res, err)
						}
					}
				}},
			} {
				name := other.name
				srv := u.boot(next(), stopPoint{})
				u.write(srv, name, 3, 9)
				release := u.gate.keep(2)
				done := make(chan string, 1)
				go func() {
					resp, err := srv.Commit(ctx, &pb.CommitRequest{})
					done <- fmt.Sprintf("%+v, %v", resp, err)
				}()
				u.gate.wait(t, 2)
				other.do()
				release()
				if got := <-done; !strings.Contains(got, "success:true") {
					t.Fatalf("%s: Commit = %s", name, got)
				}
				if name == "append" {
					u.wrote("foreign", 10)
				}
				u.wrote(name, 3, 9)
				u.check("after a concurrent "+name, "overwrite")
			}

			// Dead gateways: a later one plans from the stored intent, on the table as
			// it is then.
			for i, stop := range []stopPoint{stopPrepareResponse, stopBeforeTable(2), stopAfterTable(2), stopPrepareResponse} {
				name, id := fmt.Sprintf("%s %d", stop, i), int64(20+2*i)
				run := next()
				srv := u.boot(run, stop)
				u.write(srv, name, 1, 3, id)
				if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err == nil && resp.Success {
					t.Fatalf("%s: Commit = %+v", name, resp)
				}
				u.stopped(run, u.ns+".flat", u.ns+".parts")
				foreign := []int64{id + 1}
				if stop == stopPrepareResponse { // both commits are still to be made
					foreign = append(foreign, 3)
				}
				u.foreignAppend("foreign", foreign...)
				u.wrote("foreign", foreign...)
				u.wrote(name, 1, 3, id)
				if i%2 == 0 {
					if _, err := u.gateway(run, stopPoint{}, u.outputs...); !datagateway.IsAlreadyCommitted(err) {
						t.Fatalf("%s: the retry got %v", name, err)
					}
				} else {
					u.boot(next(), stopPoint{})
				}
				if stop == stopPrepareResponse {
					u.check(name, "overwrite")
				}
				for _, tbl := range upsertTables {
					if n := snapshotsWith(loadLK(t, u.r, u.ns, tbl), "datuplet.run-id", run.String()); n != 1 {
						t.Errorf("%s: %s has %d snapshots of the run", name, tbl, n)
					}
				}
			}

			// A recovery without the keys cannot tell which rows to replace.
			run := next()
			srv := u.boot(run, stopPrepareResponse)
			u.write(srv, "lost", 1, 2)
			if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err == nil {
				t.Fatalf("Commit = %+v", resp)
			}
			fs, err := loadLK(t, u.r, u.ns, "flat").FS(ctx)
			u.must(err)
			in := u.unresolved().Intent.Tables[0]
			keys := slices.IndexFunc(in.Files, func(f commitproto.File) bool { return f.Content == commitproto.ContentKeys })
			if in.Strategy != commitproto.StrategyCopyOnWrite || keys < 0 {
				t.Fatalf("intent %+v", in)
			}
			u.must(fs.Remove(in.Files[keys].Path))
			before := multiset(t, loadLK(t, u.r, u.ns, in.Table))
			if _, err := u.gateway(run, stopPoint{}, u.outputs...); err == nil || !strings.Contains(err.Error(), "is gone") {
				t.Errorf("the retry got %v", err)
			}
			if in := u.unresolved(); in == nil || !in.Blocked {
				t.Errorf("intent %+v, want it blocked", in)
			}
			if got := multiset(t, loadLK(t, u.r, u.ns, in.Table)); !slices.Equal(got, before) {
				t.Errorf("rows %v, were %v", got, before)
			}
		})
	}
}

// The store refuses a second create of a survivor file, in one request and in
// parts, and keeps the first.
func TestIntegrationCopyOnWriteSurvivorOnce(t *testing.T) {
	fx := sharedFixture(t)
	ctx := context.Background()
	sch := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	gw, err := dgschema.NewSchemaFromArrow(sch)
	if err != nil {
		t.Fatal(err)
	}
	target, err := resolver(t, fx).LoadOrCreateForWrite(ctx, "gw-it", "survivor_once",
		func(context.Context) (*dgschema.Schema, error) { return gw, nil }, lakekeeper.Layout{})
	if err != nil {
		t.Fatal(err)
	}
	creds, err := currentCreds(ctx, target.VendedCreds)
	if err != nil {
		t.Fatal(err)
	}
	props, err := ioProps(creds)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{1 << 10, 11 << 20} {
		path := fmt.Sprintf("%s%s%s-%d.parquet", target.BasePath, survivorPrefix, uuid.NewString(), size)
		write := func(b byte) error {
			w, err := openIOSink(ctx, props, path, partitionUploadOptions())
			if err != nil {
				return err
			}
			_, err = w.Write(bytes.Repeat([]byte{b}, size))
			return errors.Join(err, w.Close())
		}
		if err := write('a'); err != nil {
			t.Fatalf("%d bytes: first create: %v", size, err)
		}
		if err := write('b'); err == nil || !strings.Contains(err.Error(), "PreconditionFailed") {
			t.Errorf("%d bytes: second create: %v", size, err)
		}
		key := strings.TrimPrefix(path, "s3://"+storeBucket+"/")
		obj, _, _, err := fx.storeCore(t).GetObject(ctx, storeBucket, key, minio.GetObjectOptions{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(obj)
		obj.Close()
		if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{'a'}, size)) {
			t.Errorf("%d bytes: the object changed: %d bytes, %v", size, len(got), err)
		}
	}
	uploads, err := fx.storeCore(t).ListMultipartUploads(ctx, storeBucket, "", "", "", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range uploads.Uploads {
		if strings.Contains(u.Key, survivorPrefix) {
			t.Errorf("upload left open: %s", u.Key)
		}
	}
}
