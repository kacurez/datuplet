package http_test

import (
	"context"
	"io"
	stdhttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
)

// fakeTable is a loadTable response with one snapshot carrying commitKey.
func fakeTable(tableUUID uuid.UUID, commitKey string) string {
	return `{"metadata-location":"s3://b/t/metadata/1.json","metadata":{"format-version":2,"table-uuid":"` + tableUUID.String() + `",
"location":"s3://b/t","last-sequence-number":1,"last-updated-ms":1700000000000,"last-column-id":1,"current-schema-id":0,
"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],
"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,
"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],"current-snapshot-id":42,
"snapshots":[{"snapshot-id":42,"sequence-number":1,"timestamp-ms":1700000000000,"manifest-list":"s3://b/t/metadata/s.avro",
"summary":{"operation":"append","datuplet.commit-key":"` + commitKey + `"},"schema-id":0}]}}`
}

func TestCatalogCommitProbe(t *testing.T) {
	id := uuid.New()
	done, pending, recreated := uuid.New(), uuid.New(), uuid.New()
	intent := commitproto.NewPreparedIntent(uuid.New(), id, 1, commitproto.Intent{Tables: []commitproto.TableIntent{
		{Namespace: "mart", Table: "done", TableUUID: done},
		{Namespace: "mart", Table: "pending", TableUUID: pending},
		{Namespace: "mart", Table: "recreated", TableUUID: recreated},
		{Namespace: "mart", Table: "dropped", TableUUID: uuid.New()},
	}})
	srv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		w.Header().Set("Content-Type", "application/json")
		var body string
		switch path := r.URL.Path; {
		case strings.HasSuffix(path, "/config"):
			body = `{"defaults":{},"overrides":{}}`
		case strings.HasSuffix(path, "/tables/done"):
			body = fakeTable(done, intent.CommitKeys["mart.done"])
		case strings.HasSuffix(path, "/tables/pending"):
			body = fakeTable(pending, "another")
		case strings.HasSuffix(path, "/tables/recreated"):
			body = fakeTable(uuid.New(), "another")
		default:
			w.WriteHeader(stdhttp.StatusNotFound)
			body = `{"error":{"message":"no such table","type":"NoSuchTableException","code":404}}`
		}
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()

	probe := apihttp.NewCatalogCommitProbe(srv.URL,
		func(context.Context) (string, error) { return "tok", nil },
		func(context.Context, string) (lakekeeper.Warehouse, error) {
			return lakekeeper.Warehouse{Name: "wh"}, nil
		})
	out := make([]apihttp.TableOutcome, 4)
	for i := range out {
		out[i].Status = apihttp.TableUnknown
	}
	probe(context.Background(), "lk", intent, out)

	want := []string{apihttp.TableCommitted, apihttp.TableNotCommitted, apihttp.TableUnknown, apihttp.TableUnknown}
	for i, o := range out {
		if o.Status != want[i] {
			t.Errorf("table %d: %s, want %s", i, o.Status, want[i])
		}
	}
	if out[0].SnapshotID != 42 {
		t.Errorf("snapshot = %d, want 42", out[0].SnapshotID)
	}
}
