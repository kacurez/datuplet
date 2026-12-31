// Package temporal parses the text form of the date, timestamp and
// timestamptz column types. The Data Gateway and the component SDK share it,
// so it depends on the standard library only.
package temporal

import "time"

// Date parses YYYY-MM-DD into days since the Unix epoch.
func Date(s string) (int32, error) {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return 0, err
	}
	return int32(t.Unix() / 86400), nil
}

// Timestamp parses an RFC 3339 timestamp, with or without Z or an offset,
// into microseconds since the Unix epoch. A value with an offset is converted
// to UTC and one without is taken as UTC, so the result serves both timestamp
// (no zone) and timestamptz columns.
func Timestamp(s string) (int64, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		var local error
		if t, local = time.Parse("2006-01-02T15:04:05.999999999", s); local != nil {
			return 0, err
		}
	}
	return t.UnixMicro(), nil
}
