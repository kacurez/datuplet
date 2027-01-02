package datagateway

import (
	"log"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/gatewaylimits"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// DefaultDeletedKeyBytes is the memory that the equality deletes of one read can
// take. It is also what an upsert is checked against, so that no gateway commits
// deletes that one with the same setting cannot read. The default has room for 4.19
// million deletes of any key, twice the default of gateway.maxPendingDeleteKeys: two
// upserts that commit at the same time can pass that together.
const DefaultDeletedKeyBytes int64 = 384 << 20

// DeletedKeyBudget reads DATUPLET_GATEWAY_DELETED_KEY_BYTES: unset means the
// default, an invalid value the default and a warning.
func DeletedKeyBudget() int64 {
	return deletedKeyBytesFromEnv(gatewaylimits.DeletedKeyBytesEnv, DefaultDeletedKeyBytes)
}

// CompactDeletedKeyBudget reads DATUPLET_GATEWAY_COMPACT_DELETED_KEY_BYTES like
// DeletedKeyBudget. The default is the larger of
// icebergjob.DefaultCompactDeletedKeyBytes and four times DeletedKeyBudget: a
// compaction is the way out for tables that no gateway can read.
func CompactDeletedKeyBudget() int64 {
	return deletedKeyBytesFromEnv(gatewaylimits.CompactDeletedKeyBytesEnv, max(icebergjob.DefaultCompactDeletedKeyBytes, 4*DeletedKeyBudget()))
}

func deletedKeyBytesFromEnv(name string, def int64) int64 {
	n, err := gatewaylimits.Bytes(name)
	if err != nil {
		log.Printf("data gateway: warning: %v; using %d", err, def)
	}
	if n == 0 {
		return def
	}
	return n
}

// checkReadable refuses an upsert of n keys into t, which has pending equality
// deletes, if readers could not load them all.
func checkReadable(t *outputTable, pending, n int64) error {
	budget := DeletedKeyBudget()
	most := budget / icebergjob.DeletedKeyBytes
	if pending+n <= most {
		return nil
	}
	hint := "compact the table with the iceberg-maintenance component and run it again, or use write.strategy copy_on_write, which leaves no deletes"
	if n > most {
		hint = "use write.strategy copy_on_write, which leaves no deletes, split the rows into smaller runs, or load a new table with write.mode replace"
	}
	return status.Errorf(codes.FailedPrecondition, "nothing was committed: table %s.%s has %d pending equality deletes, and this run would add %d: a reader can load %d, which take %d MiB of memory (%s); %s",
		t.bucket, t.table, pending, n, most, budget>>20, gatewaylimits.DeletedKeyBytesEnv, hint)
}
