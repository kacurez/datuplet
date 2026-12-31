package temporal

import "testing"

func TestDate(t *testing.T) {
	for s, want := range map[string]int32{"1970-01-01": 0, "1969-12-31": -1, "2026-01-02": 20455} {
		if got, err := Date(s); err != nil || got != want {
			t.Errorf("Date(%q) = %d, %v; want %d", s, got, err, want)
		}
	}
	for _, s := range []string{"", "2026-1-2", "2026-02-30", "2026-01-02T00:00:00Z", "01/02/2026"} {
		if _, err := Date(s); err == nil {
			t.Errorf("Date(%q) accepted", s)
		}
	}
}

func TestTimestamp(t *testing.T) {
	const noon = int64(1767355200_000000) // 2026-01-02T12:00:00Z
	for s, want := range map[string]int64{
		"2026-01-02T12:00:00Z":           noon,
		"2026-01-02T14:00:00+02:00":      noon,
		"2026-01-02T12:00:00":            noon,
		"2026-01-02T12:00:00.000001":     noon + 1,
		"2026-01-02T07:00:00.5-05:00":    noon + 500000,
		"1969-12-31T23:59:59.999999999Z": -1,
	} {
		if got, err := Timestamp(s); err != nil || got != want {
			t.Errorf("Timestamp(%q) = %d, %v; want %d", s, got, err, want)
		}
	}
	for _, s := range []string{"", "2026-01-02", "2026-01-02 12:00:00", "1767355200", "2026-01-02T12:00"} {
		if _, err := Timestamp(s); err == nil {
			t.Errorf("Timestamp(%q) accepted", s)
		}
	}
}
