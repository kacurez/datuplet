// Package temporal parses the text form of the date, timestamp and
// timestamptz column types. The Data Gateway and the component SDK share it,
// so it depends on the standard library only.
package temporal

import (
	"fmt"
	"regexp"
	"time"
)

// timestampRE is the accepted grammar:
// YYYY-MM-DDTHH:MM:SS[.f{1,9}][Z|±HH:MM], offset hours 00-23 and minutes
// 00-59. It is RFC 3339 with an uppercase T and Z only, an optional zone and
// at most nine fraction digits. time.Parse alone also takes one-digit hours,
// a comma fraction and offsets such as +24:00 or +01:60.
var timestampRE = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]([01]\d|2[0-3]):[0-5]\d)?$`)

// Date parses YYYY-MM-DD into days since the Unix epoch.
func Date(s string) (int32, error) {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return 0, err
	}
	return int32(t.Unix() / 86400), nil
}

// Timestamp parses a timestamp (see timestampRE) into microseconds since the
// Unix epoch; digits beyond microseconds are truncated toward the past. A
// value with an offset is converted to UTC and one without is taken as UTC,
// so the result serves both timestamp (no zone) and timestamptz columns.
func Timestamp(s string) (int64, error) {
	if !timestampRE.MatchString(s) {
		return 0, fmt.Errorf("%q is not YYYY-MM-DDTHH:MM:SS[.fraction][Z|±HH:MM]", s)
	}
	layout := "2006-01-02T15:04:05"
	if s[len(s)-1] == 'Z' || len(s) > 19 && (s[len(s)-6] == '+' || s[len(s)-6] == '-') {
		layout = time.RFC3339
	}
	// time.Parse accepts a fraction after the seconds, and checks the ranges.
	t, err := time.Parse(layout, s)
	if err != nil {
		return 0, err
	}
	return t.UnixMicro(), nil
}
