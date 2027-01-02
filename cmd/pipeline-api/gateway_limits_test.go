package main

import (
	"strings"
	"testing"

	"github.com/datuplet/datuplet/pkg/gatewaylimits"
	"github.com/datuplet/datuplet/pkg/pipeline/validate"
)

func TestGatewayLimitsFromEnv(t *testing.T) {
	for _, tc := range []struct {
		name, upsert, pending string
		want                  validate.Limits
		wantErr               string
	}{
		{"unset", "", "", validate.Limits{UpsertMaxKeys: 2000000, MaxPendingDeleteKeys: 2000000}, ""},
		{"one set", "", "5000000", validate.Limits{UpsertMaxKeys: 2000000, MaxPendingDeleteKeys: 5000000}, ""},
		{"both set", "3000", "5000", validate.Limits{UpsertMaxKeys: 3000, MaxPendingDeleteKeys: 5000}, ""},
		{"zero", "0", "", validate.Limits{}, gatewaylimits.UpsertMaxKeysEnv},
		{"not a number", "", "2e+06", validate.Limits{}, gatewaylimits.MaxPendingDeleteKeysEnv},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(gatewaylimits.UpsertMaxKeysEnv, tc.upsert)
			t.Setenv(gatewaylimits.MaxPendingDeleteKeysEnv, tc.pending)
			got, err := gatewayLimitsFromEnv()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want one that names %s", err, tc.wantErr)
				}
				return
			}
			if err != nil || *got != tc.want {
				t.Fatalf("limits = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}
