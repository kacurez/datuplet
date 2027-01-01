package datagateway

import (
	"strings"
	"testing"
)

// The operator's environment bounds the memory of an upsert; a document can only
// lower the limits.
func TestUpsertLimitsAreTheOperators(t *testing.T) {
	const keys, pending = "DATUPLET_GATEWAY_UPSERT_MAX_KEYS", "DATUPLET_GATEWAY_MAX_PENDING_DELETE_KEYS"
	for name, tc := range map[string]struct {
		env                   map[string]string
		docKeys, docPending   int64
		wantKeys, wantPending int64
		refused               string
	}{
		"defaults":                  {wantKeys: 2_000_000, wantPending: 2_000_000},
		"lowered":                   {docKeys: 10, docPending: 20, wantKeys: 10, wantPending: 20},
		"keys follow pending":       {docPending: 20, wantKeys: 20, wantPending: 20},
		"keys above the ceiling":    {docKeys: 2_000_001, refused: keys},
		"pending above the ceiling": {docPending: 100_000_000, refused: pending},
		"operator raises":           {env: map[string]string{keys: "3000000", pending: "4000000"}, docKeys: 3_000_000, wantKeys: 3_000_000, wantPending: 4_000_000},
		"operator lowers":           {env: map[string]string{keys: "5", pending: "7"}, wantKeys: 5, wantPending: 7},
		"above a lowered ceiling":   {env: map[string]string{keys: "5"}, docKeys: 6, refused: keys},
		"invalid env":               {env: map[string]string{keys: "0", pending: "many"}, wantKeys: 2_000_000, wantPending: 2_000_000},
	} {
		t.Run(name, func(t *testing.T) {
			for _, k := range []string{keys, pending} {
				t.Setenv(k, tc.env[k])
			}
			s, err := NewServerV2(&Config{RunID: "r", HTTPAddr: "127.0.0.1:0", UpsertMaxKeys: tc.docKeys, MaxPendingDeleteKeys: tc.docPending}, fakeFactory(newFakeDataPlane()))
			if tc.refused != "" {
				if err == nil || !strings.Contains(err.Error(), tc.refused) {
					t.Fatalf("NewServerV2: %v, want a refusal naming %s", err, tc.refused)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if got := s.upsertMaxKeys(); got != tc.wantKeys {
				t.Errorf("keys = %d, want %d", got, tc.wantKeys)
			}
			if got := s.maxPendingDeleteKeys(); got != tc.wantPending {
				t.Errorf("pending = %d, want %d", got, tc.wantPending)
			}
		})
	}
}
