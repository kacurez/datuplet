package storage

import (
	"strings"
	"testing"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func TestValidIdentifier(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"public", true},
		{"my_table", true},
		{"a.b-c_d", true},
		{"A1", true},
		{strings.Repeat("a", 128), true}, // boundary: 128 chars exactly
		{"", false},
		{"_starts_with_underscore", true},
		{"_", true},
		{"-dash-first", false},
		{"..", false},
		{"with/slash", false},
		{"with space", false},
		{"with%2e", false},
		{"with\x00null", false},
		{strings.Repeat("a", 129), false}, // boundary + 1
	}
	for _, tc := range cases {
		if got := ValidIdentifier(tc.in); got != tc.want {
			t.Errorf("ValidIdentifier(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// Every bucket and table a pipeline may declare can be browsed, compacted and
// deleted through the storage API.
func TestValidIdentifier_AdmitsDeclarableNames(t *testing.T) {
	for _, table := range []string{"_events", "a", "_", "orders_2026", strings.Repeat("t", 128)} {
		for _, bucket := range []string{"raw", "1raw", strings.Repeat("b", 63)} {
			if f := iospec.ValidateOutputs("outputs", []iospec.Output{{Table: bucket + "." + table}}); len(f) != 0 {
				t.Fatalf("%s.%s: %+v", bucket, table, f)
			}
			if !ValidIdentifier(bucket) || !ValidIdentifier(table) {
				t.Errorf("%s.%s is declarable but not a storage identifier", bucket, table)
			}
		}
	}
	tooLong := "raw." + strings.Repeat("t", 129)
	if f := iospec.ValidateOutputs("outputs", []iospec.Output{{Table: tooLong}}); len(f) == 0 {
		t.Error("a 129-character table name is declarable")
	}
}
