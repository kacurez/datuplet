package iospec

import (
	"testing"
	"time"
)

// lastSpellings says which values of read.last are valid.
var lastSpellings = map[string]bool{
	"1d": true, "7d": true, "36h": true, "99999d": true, "99999h": true,
	"0d": false, "07d": false, "-1d": false, "+1d": false, "1.5d": false, "100000d": false,
	"7": false, "d": false, "7D": false, "7 d": false, " 7d": false, "7d ": false, "7m": false, "1w": false, "1d12h": false, "P7D": false,
}

func TestCutoff(t *testing.T) {
	for _, tc := range []struct{ run, last, want string }{
		{"2026-01-10T15:04:05.678Z", "7d", "2026-01-03T00:00:00Z"},
		{"2026-01-10T23:59:59.999Z", "1d", "2026-01-09T00:00:00Z"},
		{"2026-01-10T00:00:00.000Z", "1d", "2026-01-09T00:00:00Z"},
		{"2026-01-10T15:04:05.678Z", "1h", "2026-01-10T14:00:00Z"},
		{"2026-01-10T15:59:59.999Z", "36h", "2026-01-09T03:00:00Z"},
		{"2026-01-10T15:00:00.000Z", "1h", "2026-01-10T14:00:00Z"},
		{"2026-01-10T00:30:00.000Z", "24h", "2026-01-09T00:00:00Z"},
		{"2026-01-10T01:30:00+02:00", "1d", "2026-01-08T00:00:00Z"}, // January 9 in UTC
		{"2026-01-10T01:15:00+05:30", "1h", "2026-01-09T18:00:00Z"}, // 19:45 in UTC
		{"2024-03-01T10:00:00Z", "1d", "2024-02-29T00:00:00Z"},
		{"2026-01-10T00:00:00Z", "99999d", "1752-03-28T00:00:00Z"},
	} {
		run, err := time.Parse(time.RFC3339, tc.run)
		if err != nil {
			t.Fatal(err)
		}
		got, err := (&Read{Last: tc.last}).Cutoff(run)
		if err != nil || got.Format(time.RFC3339Nano) != tc.want {
			t.Errorf("run %s, last %s: %v, %v; want %s", tc.run, tc.last, got, err, tc.want)
		}
	}
	for last, ok := range lastSpellings {
		if _, err := (&Read{Last: last}).Cutoff(time.Now()); (err == nil) != ok {
			t.Errorf("last %q: err = %v, want valid = %v", last, err, ok)
		}
	}
}
