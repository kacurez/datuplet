package charttmpl

import (
	"fmt"
	"os"
	"path/filepath"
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
		{
			// Times 96 this overflows int64.
			[]string{"maxPendingDeleteKeys=500000000000000000"},
			"gatewayLimits.maxPendingDeleteKeys 500000000000000000 is more than 100000000",
		},
		{
			[]string{"maxPendingDeleteKeys=100000001", "deletedKeyBytes=68719476736"},
			"gatewayLimits.maxPendingDeleteKeys 100000001 is more than 100000000",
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

// TestGatewayLimitsWholeNumbers: what Helm's int64 would silently change is
// refused, and every accepted form renders as plain digits.
func TestGatewayLimitsWholeNumbers(t *testing.T) {
	const key = "gatewayLimits.upsertMaxKeys"
	for _, tc := range []struct{ flag, value, want string }{
		{"--set-json", "1.5", "1.5 is not a whole number"},
		{"--set", "true", "true is not a whole number"},
		{"--set-string", "1Gi", `"1Gi" is not a whole number`},
		{"--set-string", "2e+06", `"2e+06" is not a whole number`},
		{"--set-json", "[1]", "[1] is not a whole number"},
		{"--set-string", "5000000000000000009", `"5000000000000000009" is too large`},
		{"--set-json", "1e19", "10000000000000000000 is too large"},
	} {
		refused(t, "datuplet", key+" "+tc.want, tc.flag, key+"="+tc.value)
	}
	// validate.yaml computes with these two.
	for _, name := range []string{"maxPendingDeleteKeys", "deletedKeyBytes"} {
		refused(t, "datuplet", "gatewayLimits."+name+` "1Gi" is not a whole number`, setLimits(name+"=1Gi")...)
	}

	for _, tc := range []struct{ flag, value, want string }{
		{"--set-string", "050000000", "50000000"},
		{"--set-string", "50000000", "50000000"},
		{"--set-json", "50000000", "50000000"},
		{"--set-json", "5e7", "50000000"},
		{"--set-json", "10000000000", "10000000000"},
	} {
		env := map[string]string{gatewaylimits.UpsertMaxKeysEnv: tc.want}
		want := map[string]map[string]string{operatorContainer: env, apiContainer: env}
		if got := limitEnv(t, tc.flag, key+"="+tc.value); !reflect.DeepEqual(got, want) {
			t.Errorf("%s %s: got %v, want %v", tc.flag, tc.value, got, want)
		}
	}
	// A YAML int, from a values file.
	file := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(file, []byte("gatewayLimits:\n  upsertMaxKeys: 50000000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := limitEnv(t, "--values", file)[apiContainer][gatewaylimits.UpsertMaxKeysEnv]; got != "50000000" {
		t.Errorf("values file: got %q", got)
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
