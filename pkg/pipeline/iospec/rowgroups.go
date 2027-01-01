package iospec

// Bounds of the gateway settings that shape Parquet row groups. The CRD has
// the same.
const (
	MinBufferSize   = 1 << 20
	MaxBufferSize   = 1 << 30
	MinRowGroupSize = 1024
	MaxRowGroupSize = 1 << 20
)

// MaxUpsertKeys bounds gateway.upsertMaxKeys and gateway.maxPendingDeleteKeys.
// The CRD has the same. A gateway allows less, see its environment.
const MaxUpsertKeys = 100_000_000

// DefaultMaxPendingDeleteKeys is the default of the gateway's ceilings for
// gateway.maxPendingDeleteKeys and gateway.upsertMaxKeys.
const DefaultMaxPendingDeleteKeys = 2_000_000

// ValidateRowGroupSettings checks a buffer size in bytes and a row group size
// in rows, found at the two paths, against their bounds. Zero is unset.
func ValidateRowGroupSettings(bufferPath string, bufferSize int64, rowGroupPath string, rowGroupSize int64) []Finding {
	var findings []Finding
	check := func(path string, value, lowest, highest int64) {
		if value != 0 && (value < lowest || value > highest) {
			findings = append(findings, errorf(path, "%s=%d is not in %d-%d", path, value, lowest, highest))
		}
	}
	check(bufferPath, bufferSize, MinBufferSize, MaxBufferSize)
	check(rowGroupPath, rowGroupSize, MinRowGroupSize, MaxRowGroupSize)
	return findings
}

// ValidateUpsertSettings checks the key limits of write.mode upsert, found at
// the two paths. Nil is unset.
func ValidateUpsertSettings(keysPath string, maxKeys *int64, pendingPath string, maxPending *int64) []Finding {
	var findings []Finding
	check := func(path string, value *int64) {
		if value != nil && (*value < 1 || *value > MaxUpsertKeys) {
			findings = append(findings, errorf(path, "%s=%d is not in 1-%d", path, *value, int64(MaxUpsertKeys)))
		}
	}
	check(keysPath, maxKeys)
	check(pendingPath, maxPending)
	return findings
}
