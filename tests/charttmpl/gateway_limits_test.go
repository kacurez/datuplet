package charttmpl

import (
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/gatewaylimits"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// limitEnv returns the gateway limit variables of every container that has one,
// keyed by "<workload>/<container>".
func limitEnv(t *testing.T, args ...string) map[string]map[string]string {
	t.Helper()
	got := map[string]map[string]string{}
	for name, p := range pods(t, render(t, "datuplet", args...)) {
		for _, c := range slices.Concat(p.spec.InitContainers, p.spec.Containers) {
			for _, e := range c.Env {
				switch e.Name {
				case gatewaylimits.UpsertMaxKeysEnv, gatewaylimits.MaxPendingDeleteKeysEnv,
					gatewaylimits.DeletedKeyBytesEnv, gatewaylimits.CompactDeletedKeyBytesEnv,
					gatewaylimits.CommitTimeoutEnv:
					key := name + "/" + c.Name
					if got[key] == nil {
						got[key] = map[string]string{}
					}
					got[key][e.Name] = e.Value
				}
			}
		}
	}
	return got
}

const (
	operatorContainer = "Deployment/pipeline-operator/operator"
	apiContainer      = "Deployment/pipeline-api/pipeline-api"
)

func TestGatewayLimitsUnset(t *testing.T) {
	for name, args := range map[string][]string{
		"default":   nil,
		"null":      {"--set", "gatewayLimits.upsertMaxKeys=null", "--set-json", "gatewayLimits.commitTimeout=null"},
		"empty":     {"--set", "gatewayLimits.deletedKeyBytes="},
		"no block":  {"--set", "gatewayLimits=null"},
		"dev setup": {"--values", devValuesForDatuplet(t)},
	} {
		if got := limitEnv(t, args...); len(got) != 0 {
			t.Errorf("%s: limit variables rendered: %v", name, got)
		}
	}
}

func TestGatewayLimitsRendered(t *testing.T) {
	// From a values file, where Helm reads numbers as floats.
	got := limitEnv(t, "--set-json", `gatewayLimits={"upsertMaxKeys":50000000,"maxPendingDeleteKeys":10000000,`+
		`"deletedKeyBytes":2000000000,"compactDeletedKeyBytes":68719476736,"commitTimeout":"10m"}`)
	want := map[string]map[string]string{
		operatorContainer: {
			gatewaylimits.UpsertMaxKeysEnv:          "50000000",
			gatewaylimits.MaxPendingDeleteKeysEnv:   "10000000",
			gatewaylimits.DeletedKeyBytesEnv:        "2000000000",
			gatewaylimits.CompactDeletedKeyBytesEnv: "68719476736",
			gatewaylimits.CommitTimeoutEnv:          "10m",
		},
		apiContainer: {
			gatewaylimits.UpsertMaxKeysEnv:        "50000000",
			gatewaylimits.MaxPendingDeleteKeysEnv: "10000000",
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("limit variables:\n got %v\nwant %v", got, want)
	}

	// 0 is set, so that the process refuses it; it is not ignored.
	got = limitEnv(t, "--set", "gatewayLimits.upsertMaxKeys=0")
	zero := map[string]string{gatewaylimits.UpsertMaxKeysEnv: "0"}
	if want := map[string]map[string]string{operatorContainer: zero, apiContainer: zero}; !reflect.DeepEqual(got, want) {
		t.Errorf("zero: got %v, want %v", got, want)
	}
}

// setLimits turns "key=value" pairs into helm arguments.
func setLimits(values ...string) []string {
	var args []string
	for _, v := range values {
		args = append(args, "--set", "gatewayLimits."+v)
	}
	return args
}

func TestGatewayLimitsRefused(t *testing.T) {
	for _, tc := range []struct {
		values []string
		want   string
	}{
		{
			[]string{"maxPendingDeleteKeys=10000000", "deletedKeyBytes=500000000"},
			"gatewayLimits.maxPendingDeleteKeys 10000000 needs gatewayLimits.deletedKeyBytes of at least 960000000 (96 bytes per key); it is 500000000",
		},
		{
			[]string{"maxPendingDeleteKeys=10000000"},
			"gatewayLimits.maxPendingDeleteKeys 10000000 needs gatewayLimits.deletedKeyBytes of at least 960000000 (96 bytes per key); it is 402653184",
		},
		{
			[]string{"deletedKeyBytes=100000000"},
			"gatewayLimits.maxPendingDeleteKeys 2000000 needs gatewayLimits.deletedKeyBytes of at least 192000000 (96 bytes per key); it is 100000000",
		},
		{
			[]string{"deletedKeyBytes=500000000", "compactDeletedKeyBytes=499999999"},
			"gatewayLimits.compactDeletedKeyBytes 499999999 is less than gatewayLimits.deletedKeyBytes 500000000",
		},
		{
			[]string{"compactDeletedKeyBytes=300000000"},
			"gatewayLimits.compactDeletedKeyBytes 300000000 is less than gatewayLimits.deletedKeyBytes 402653184",
		},
	} {
		refused(t, "datuplet", tc.want, setLimits(tc.values...)...)
	}
}

func TestGatewayLimitsAccepted(t *testing.T) {
	for _, values := range [][]string{
		{"maxPendingDeleteKeys=1000000", "deletedKeyBytes=96000000"},
		{"upsertMaxKeys=100000000"},
		{"deletedKeyBytes=500000000", "compactDeletedKeyBytes=500000000"},
	} {
		render(t, "datuplet", setLimits(values...)...)
	}
}

// TestGatewayLimitsConstants keeps the numbers of templates/validate.yaml those
// of the code.
func TestGatewayLimitsConstants(t *testing.T) {
	// The default read budget against a set pending limit.
	most := datagateway.DefaultDeletedKeyBytes / icebergjob.DeletedKeyBytes
	pending := func(n int64) []string { return setLimits(fmt.Sprintf("maxPendingDeleteKeys=%d", n)) }
	render(t, "datuplet", pending(most)...)
	refused(t, "datuplet", "gatewayLimits.maxPendingDeleteKeys", pending(most+1)...)

	// The default pending limit against a set read budget.
	least := iospec.DefaultMaxPendingDeleteKeys * int64(icebergjob.DeletedKeyBytes)
	budget := func(n int64) []string { return setLimits(fmt.Sprintf("deletedKeyBytes=%d", n)) }
	render(t, "datuplet", budget(least)...)
	refused(t, "datuplet", "gatewayLimits.deletedKeyBytes", budget(least-1)...)
}
