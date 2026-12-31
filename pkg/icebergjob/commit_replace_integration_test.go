//go:build integration

package icebergjob

import (
	"testing"

	"github.com/apache/iceberg-go"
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
