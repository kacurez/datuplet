//go:build integration

package icebergjob

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestIntegrationFullLoadReplacesEverything(t *testing.T) {
	for _, partitioned := range []bool{false, true} {
		name := map[bool]string{false: "replace_unpart", true: "replace_part"}[partitioned]
		t.Run(name, func(t *testing.T) {
			e := newCmpEnv(t, name, partitioned, iceberg.Properties{
				icebergtable.PropertyFormatVersion: "3",
				icebergtable.WriteDeleteModeKey:    icebergtable.WriteModeMergeOnRead,
			})
			checkReplace(t, e.cat, e.ident, partitioned, e.writeFile)
		})
	}
}

func TestIntegrationReplacePartitions(t *testing.T) {
	for version, retries := range map[string]string{"2": "4", "3": "0"} {
		t.Run("v"+version, func(t *testing.T) {
			e := newCmpEnv(t, "replace_partitions_v"+version, true, iceberg.Properties{
				icebergtable.PropertyFormatVersion: version,
				icebergtable.CommitNumRetriesKey:   retries,
				icebergtable.WriteDeleteModeKey:    icebergtable.WriteModeMergeOnRead,
			})
			checkReplacePartitions(t, e.cat, e.ident, e.writeFile, func(race func()) catalog.Catalog {
				return &hookCatalog{Catalog: e.cat, commit: func(n int, next func() (icebergtable.Metadata, string, error)) (icebergtable.Metadata, string, error) {
					if n == 1 {
						race()
					}
					return next()
				}}
			})
		})
	}
}
