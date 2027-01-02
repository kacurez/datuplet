package gatewaylimits

import (
	"strings"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	keys := func(env string) (any, error) { return Keys(env) }
	bytes := func(env string) (any, error) { return Bytes(env) }
	duration := func(env string) (any, error) { return Duration(env) }
	type values map[string]any
	keyValues := values{"": int64(0), "1": int64(1), "100000000": int64(100_000_000), " 5 ": int64(5)}
	byteValues := values{"": int64(0), "1048576": int64(1 << 20), "68719476736": int64(64 << 30), " 2097152 ": int64(2 << 20)}
	keyErrors := []string{"0", "-1", "100000001", "many", "2e+06", " ", "1 000"}
	byteErrors := []string{"0", "1048575", "68719476737", "2GiB", "2e+06", " "}

	for env, tc := range map[string]struct {
		parse   func(string) (any, error)
		valid   values
		invalid []string
	}{
		"DATUPLET_GATEWAY_UPSERT_MAX_KEYS":           {keys, keyValues, keyErrors},
		"DATUPLET_GATEWAY_MAX_PENDING_DELETE_KEYS":   {keys, keyValues, keyErrors},
		"DATUPLET_GATEWAY_DELETED_KEY_BYTES":         {bytes, byteValues, byteErrors},
		"DATUPLET_GATEWAY_COMPACT_DELETED_KEY_BYTES": {bytes, byteValues, byteErrors},
		"DATUPLET_GATEWAY_COMMIT_TIMEOUT": {
			duration,
			values{"": time.Duration(0), "10s": 10 * time.Second, "1h": time.Hour, " 10m ": 10 * time.Minute},
			[]string{"0", "9.999s", "1h0m0.001s", "300", "soon", "2e+06", " "},
		},
	} {
		for v, want := range tc.valid {
			t.Setenv(env, v)
			if got, err := tc.parse(env); err != nil || got != want {
				t.Errorf("%s=%q: %v, %v; want %v", env, v, got, err, want)
			}
		}
		for _, v := range tc.invalid {
			t.Setenv(env, v)
			if got, err := tc.parse(env); err == nil || !strings.Contains(err.Error(), env+"=") {
				t.Errorf("%s=%q: %v, %v; want an error that names the variable", env, v, got, err)
			}
		}
	}
}
