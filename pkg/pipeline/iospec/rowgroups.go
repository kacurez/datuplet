package iospec

// Bounds of the gateway settings that shape Parquet row groups. The CRD has
// the same.
const (
	MinBufferSize   = 1 << 20
	MaxBufferSize   = 1 << 30
	MinRowGroupSize = 1024
	MaxRowGroupSize = 1 << 20
)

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
