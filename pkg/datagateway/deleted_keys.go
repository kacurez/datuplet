package datagateway

import (
	"log"
	"os"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// The memory that the equality deletes of one read can take. It is also what an
// upsert is checked against, so that no gateway commits deletes that one with the
// same setting cannot read. The default has room for 4.19 million deletes of any
// key, twice the default of gateway.maxPendingDeleteKeys: two upserts that commit
// at the same time can pass that together.
const (
	deletedKeyBytesEnv           = "DATUPLET_GATEWAY_DELETED_KEY_BYTES"
	DefaultDeletedKeyBytes int64 = 384 << 20
	minDeletedKeyBytes     int64 = 1 << 20
	maxDeletedKeyBytes     int64 = 64 << 30
)

// DeletedKeyBudget reads DATUPLET_GATEWAY_DELETED_KEY_BYTES, a byte count in
// 1 MiB-64 GiB: unset means the default, anything else the default and a warning.
func DeletedKeyBudget() int64 {
	v := os.Getenv(deletedKeyBytesEnv)
	if v == "" {
		return DefaultDeletedKeyBytes
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < minDeletedKeyBytes || n > maxDeletedKeyBytes {
		log.Printf("data gateway: warning: %s=%q is not a byte count in %d-%d; using %d", deletedKeyBytesEnv, v, minDeletedKeyBytes, maxDeletedKeyBytes, DefaultDeletedKeyBytes)
		return DefaultDeletedKeyBytes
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
		t.bucket, t.table, pending, n, most, budget>>20, deletedKeyBytesEnv, hint)
}
