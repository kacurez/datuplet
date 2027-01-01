package http

import (
	"context"
	"log"

	icebergtable "github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
)

// CommitProbe sets the Status and SnapshotID of each outcome from what the
// catalog holds; outcomes is in the order of the intent's tables. It leaves a
// table it cannot tell about as it is.
type CommitProbe func(ctx context.Context, lakekeeperProjectID string, intent *commitproto.PreparedIntent, outcomes []TableOutcome)

// NewCatalogCommitProbe looks for the intent's commit keys in the snapshot
// summaries of lakekeeper tables, as the user of ctx.
func NewCatalogCommitProbe(lakekeeperURL string, token catalogwriter.TokenProvider,
	warehouse func(ctx context.Context, lakekeeperProjectID string) (lakekeeper.Warehouse, error)) CommitProbe {
	return func(ctx context.Context, lk string, intent *commitproto.PreparedIntent, outcomes []TableOutcome) {
		wh, err := warehouse(ctx, lk)
		if err != nil {
			log.Printf("pipeline state: probe: warehouse of project %s: %v", lk, err)
			return
		}
		cli, err := catalogwriter.NewClient(ctx, catalogwriter.ClientConfig{
			Name: "datuplet-pipeline-api-state", URI: lakekeeperURL,
			Warehouse: wh.Name, ProjectID: lk, TokenProvider: token,
		})
		if err != nil {
			log.Printf("pipeline state: probe: open catalog: %v", err)
			return
		}
		for i := range intent.Intent.Tables {
			t := &intent.Intent.Tables[i]
			tbl, err := cli.Catalog.LoadTable(ctx, icebergtable.Identifier{t.Namespace, t.Table})
			if err != nil {
				log.Printf("pipeline state: probe: load %s: %v", t.Name(), err)
				continue
			}
			// A recreated table says nothing about the old one.
			if tbl.Metadata().TableUUID() != t.TableUUID {
				continue
			}
			outcomes[i].Status = TableNotCommitted
			for _, s := range tbl.Metadata().Snapshots() {
				if s.Summary != nil && s.Summary.Properties["datuplet.commit-key"] == intent.CommitKeys[t.Name()] {
					outcomes[i].Status, outcomes[i].SnapshotID = TableCommitted, s.SnapshotID
				}
			}
		}
	}
}
