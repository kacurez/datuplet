// Package gatewaylimits defines the limits that an operator sets on every Data
// Gateway: the environment variables, their ranges and how they are read. It is a
// leaf, so that the processes that only check or pass on a limit do not link the
// data plane. The defaults are the gateway's.
package gatewaylimits

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

const (
	// UpsertMaxKeysEnv and MaxPendingDeleteKeysEnv are read with Keys.
	UpsertMaxKeysEnv        = "DATUPLET_GATEWAY_UPSERT_MAX_KEYS"
	MaxPendingDeleteKeysEnv = "DATUPLET_GATEWAY_MAX_PENDING_DELETE_KEYS"
	// DeletedKeyBytesEnv and CompactDeletedKeyBytesEnv are read with Bytes.
	DeletedKeyBytesEnv        = "DATUPLET_GATEWAY_DELETED_KEY_BYTES"
	CompactDeletedKeyBytesEnv = "DATUPLET_GATEWAY_COMPACT_DELETED_KEY_BYTES"
	// CommitTimeoutEnv is read with Duration.
	CommitTimeoutEnv = "DATUPLET_GATEWAY_COMMIT_TIMEOUT"
)

const (
	minBytes    int64 = 1 << 20
	maxBytes    int64 = 64 << 30
	minDuration       = 10 * time.Second
	maxDuration       = time.Hour
)

// Keys reads a number of keys, 1 to iospec.MaxUpsertKeys, from the variable env.
// It returns 0 if the variable is unset or empty, and an error that names it for
// any other value; so do Bytes and Duration.
func Keys(env string) (int64, error) {
	return integer(env, "an integer", 1, iospec.MaxUpsertKeys)
}

// Bytes reads a byte count, 1 MiB to 64 GiB, from the variable env.
func Bytes(env string) (int64, error) {
	return integer(env, "a byte count", minBytes, maxBytes)
}

// Duration reads a Go duration, 10s to 1h, from the variable env.
func Duration(env string) (time.Duration, error) {
	v := os.Getenv(env)
	if v == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil || d < minDuration || d > maxDuration {
		return 0, fmt.Errorf("%s=%q is not a duration in %s-%s", env, v, minDuration, maxDuration)
	}
	return d, nil
}

func integer(env, kind string, lowest, highest int64) (int64, error) {
	v := os.Getenv(env)
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < lowest || n > highest {
		return 0, fmt.Errorf("%s=%q is not %s in %d-%d", env, v, kind, lowest, highest)
	}
	return n, nil
}
