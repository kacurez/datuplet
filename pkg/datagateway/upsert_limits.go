package datagateway

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// The keys of an upsert are kept in memory, by the writing gateway and by every
// reader of the table. The operator of the gateway sets how many there may be; a
// document can only lower that.
const (
	upsertMaxKeysEnv        = "DATUPLET_GATEWAY_UPSERT_MAX_KEYS"
	maxPendingDeleteKeysEnv = "DATUPLET_GATEWAY_MAX_PENDING_DELETE_KEYS"
)

// ceilingFromEnv reads a limit of 1 to iospec.MaxUpsertKeys: unset means the
// default, anything else the default and a warning.
func ceilingFromEnv(name string) int64 {
	v := os.Getenv(name)
	if v == "" {
		return iospec.DefaultMaxPendingDeleteKeys
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 1 || n > iospec.MaxUpsertKeys {
		log.Printf("data gateway: warning: %s=%q is not an integer in 1-%d; using %d", name, v, int64(iospec.MaxUpsertKeys), int64(iospec.DefaultMaxPendingDeleteKeys))
		return iospec.DefaultMaxPendingDeleteKeys
	}
	return n
}

// upsertLimits returns the keys a run may write to an upserted table and the
// equality deletes such a table may have pending. It fails when cfg asks for more
// than the operator allows.
func upsertLimits(cfg *Config) (maxKeys, maxPending int64, err error) {
	limit := func(setting string, value int64, env string) (int64, error) {
		ceiling := ceilingFromEnv(env)
		if value > ceiling {
			return 0, fmt.Errorf("gateway.%s=%d is more than this gateway allows (%d, set by the operator with %s): a document can only lower the limit", setting, value, ceiling, env)
		}
		if value <= 0 {
			return ceiling, nil
		}
		return value, nil
	}
	if maxPending, err = limit("maxPendingDeleteKeys", cfg.MaxPendingDeleteKeys, maxPendingDeleteKeysEnv); err != nil {
		return 0, 0, err
	}
	if maxKeys, err = limit("upsertMaxKeys", cfg.UpsertMaxKeys, upsertMaxKeysEnv); err != nil {
		return 0, 0, err
	}
	// By default no more than can be pending: Commit would refuse them.
	if cfg.UpsertMaxKeys <= 0 {
		maxKeys = min(maxKeys, maxPending)
	}
	return maxKeys, maxPending, nil
}
