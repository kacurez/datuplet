package datagateway

import (
	"fmt"
	"log"

	"github.com/datuplet/datuplet/pkg/gatewaylimits"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// ceilingFromEnv reads the operator's limit on the keys of an upsert, which the
// writing gateway and every reader of the table keep in memory; a document can only
// lower it. Unset means the default, an invalid value the default and a warning.
func ceilingFromEnv(name string) int64 {
	n, err := gatewaylimits.Keys(name)
	if err != nil {
		log.Printf("data gateway: warning: %v; using %d", err, int64(iospec.DefaultMaxPendingDeleteKeys))
	}
	if n == 0 {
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
	if maxPending, err = limit("maxPendingDeleteKeys", cfg.MaxPendingDeleteKeys, gatewaylimits.MaxPendingDeleteKeysEnv); err != nil {
		return 0, 0, err
	}
	if maxKeys, err = limit("upsertMaxKeys", cfg.UpsertMaxKeys, gatewaylimits.UpsertMaxKeysEnv); err != nil {
		return 0, 0, err
	}
	// By default no more than can be pending: Commit would refuse them.
	if cfg.UpsertMaxKeys <= 0 {
		maxKeys = min(maxKeys, maxPending)
	}
	return maxKeys, maxPending, nil
}
