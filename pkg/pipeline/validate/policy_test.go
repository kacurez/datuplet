package validate

import (
	"encoding/json"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/yaml"
)

// TestPolicy_ResourcesAgainstMax exercises the resource-reject rules (RFC 026
// §4.4): unset resources produce nothing; every requests/limits entry is
// checked against the registry Max across the full ResourceList (cpu, memory,
// ephemeral-storage, extended resources), with unlisted names and over-max
// quantities each yielding an error finding.
func TestPolicy_ResourcesAgainstMax(t *testing.T) {
	q := resource.MustParse
	tests := []struct {
		name       string
		rr         *corev1.ResourceRequirements
		max        corev1.ResourceList
		wantCount  int
		wantSubstr string
	}{
		{
			name:      "no resources set yields no findings",
			rr:        nil,
			max:       corev1.ResourceList{corev1.ResourceCPU: q("2")},
			wantCount: 0,
		},
		{
			name:       "limits cpu exceeds max",
			rr:         &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: q("4")}},
			max:        corev1.ResourceList{corev1.ResourceCPU: q("2")},
			wantCount:  1,
			wantSubstr: "exceeds registry max",
		},
		{
			name:       "requests memory exceeds max",
			rr:         &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: q("3Gi")}},
			max:        corev1.ResourceList{corev1.ResourceMemory: q("2Gi")},
			wantCount:  1,
			wantSubstr: "exceeds registry max",
		},
		{
			name:       "ephemeral-storage exceeds max proves full list",
			rr:         &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceEphemeralStorage: q("20Gi")}},
			max:        corev1.ResourceList{corev1.ResourceEphemeralStorage: q("10Gi")},
			wantCount:  1,
			wantSubstr: "exceeds registry max",
		},
		{
			name:       "extended resource not listed in max",
			rr:         &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): q("1")}},
			max:        corev1.ResourceList{corev1.ResourceCPU: q("2")},
			wantCount:  1,
			wantSubstr: "not listed in registry max",
		},
		{
			name:      "under max passes",
			rr:        &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: q("1")}},
			max:       corev1.ResourceList{corev1.ResourceCPU: q("2")},
			wantCount: 0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := checkResourcesAgainstMax(tc.rr, tc.max, "stages[0].components[0]", "c")
			if len(got) != tc.wantCount {
				t.Fatalf("want %d findings, got %d: %+v", tc.wantCount, len(got), got)
			}
			if tc.wantSubstr != "" && !strings.Contains(got[0].Message, tc.wantSubstr) {
				t.Fatalf("want message containing %q, got %+v", tc.wantSubstr, got)
			}
			for _, f := range got {
				if f.Severity != severityError {
					t.Fatalf("want severity %q, got %+v", severityError, f)
				}
			}
		})
	}
}

// gatewayFindings filters findings down to gateway-bounds violations.
func gatewayFindings(findings []Finding) []Finding {
	var out []Finding
	for _, f := range findings {
		if strings.HasPrefix(f.Path, "gateway.") {
			out = append(out, f)
		}
	}
	return out
}

// The bounds of bufferSize and rowGroupSize hold without a policy, and the CRD
// has the same.
func TestRowGroupSettingsBounds(t *testing.T) {
	for _, tc := range []struct {
		gw   datupletv1.GatewaySpec
		want string // path of the finding
	}{
		{datupletv1.GatewaySpec{}, ""},
		{datupletv1.GatewaySpec{BufferSize: 1 << 20, RowGroupSize: 1024}, ""},
		{datupletv1.GatewaySpec{BufferSize: 1 << 30, RowGroupSize: 1 << 20}, ""},
		{datupletv1.GatewaySpec{BufferSize: 1<<20 - 1}, "gateway.bufferSize"},
		{datupletv1.GatewaySpec{BufferSize: 1<<30 + 1}, "gateway.bufferSize"},
		{datupletv1.GatewaySpec{BufferSize: -1}, "gateway.bufferSize"},
		{datupletv1.GatewaySpec{RowGroupSize: 1023}, "gateway.rowGroupSize"},
		{datupletv1.GatewaySpec{RowGroupSize: 1<<20 + 1}, "gateway.rowGroupSize"},
		{datupletv1.GatewaySpec{UpsertMaxKeys: new(int64(1)), MaxPendingDeleteKeys: new(int64(iospec.MaxUpsertKeys))}, ""},
		{datupletv1.GatewaySpec{UpsertMaxKeys: new(int64(-1))}, "gateway.upsertMaxKeys"},
		{datupletv1.GatewaySpec{UpsertMaxKeys: new(int64(0))}, "gateway.upsertMaxKeys"},
		{datupletv1.GatewaySpec{MaxPendingDeleteKeys: new(int64(0))}, "gateway.maxPendingDeleteKeys"},
		{datupletv1.GatewaySpec{MaxPendingDeleteKeys: new(int64(iospec.MaxUpsertKeys + 1))}, "gateway.maxPendingDeleteKeys"},
	} {
		p := pipelineWithComponent("c", nil)
		p.Spec.Gateway = tc.gw
		got := ""
		for _, f := range gatewayFindings(ValidateTyped(p, nil, nil, nil)) {
			got += f.Path
		}
		if got != tc.want {
			t.Errorf("%+v: findings %q, want %q", tc.gw, got, tc.want)
		}
	}

	raw, err := os.ReadFile("../../../charts/datuplet/crds/datuplet.io_pipelines.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(raw, &crd); err != nil {
		t.Fatal(err)
	}
	gateway := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties["gateway"].Properties
	for name, want := range map[string][2]float64{
		"bufferSize":   {iospec.MinBufferSize, iospec.MaxBufferSize},
		"rowGroupSize": {iospec.MinRowGroupSize, iospec.MaxRowGroupSize},

		"upsertMaxKeys":        {1, iospec.MaxUpsertKeys},
		"maxPendingDeleteKeys": {1, iospec.MaxUpsertKeys},
	} {
		p, ok := gateway[name]
		if !ok || p.Minimum == nil || p.Maximum == nil || *p.Minimum != want[0] || *p.Maximum != want[1] {
			t.Errorf("CRD gateway.%s = %+v, want bounds %v", name, p, want)
		}
	}
}

func TestGatewayCeilings(t *testing.T) {
	limits := &Limits{UpsertMaxKeys: 3000, MaxPendingDeleteKeys: 5000}
	const tooLarge = iospec.MaxUpsertKeys + 1
	for _, tc := range []struct {
		name            string
		limits          *Limits
		upsert, pending int64 // 0: unset
		want            []string
	}{
		{"unset", limits, 0, 0, nil},
		{"below", limits, 2999, 4999, nil},
		{"at", limits, 3000, 5000, nil},
		{"upsertMaxKeys above maxPendingDeleteKeys", limits, 3000, 2000, nil},
		{"upsertMaxKeys above", limits, 3001, 5000, []string{
			"gateway.upsertMaxKeys: 3001 is more than this installation allows (3000); lower it, or ask the operator to raise gatewayLimits.upsertMaxKeys"}},
		{"maxPendingDeleteKeys above", limits, 3000, 5001, []string{
			"gateway.maxPendingDeleteKeys: 5001 is more than this installation allows (5000); lower it, or ask the operator to raise gatewayLimits.maxPendingDeleteKeys"}},
		{"nil limits", nil, iospec.MaxUpsertKeys, iospec.MaxUpsertKeys, nil},
		{"out of the fixed range", limits, tooLarge, tooLarge, []string{
			"gateway.upsertMaxKeys: gateway.upsertMaxKeys=100000001 is not in 1-100000000",
			"gateway.maxPendingDeleteKeys: gateway.maxPendingDeleteKeys=100000001 is not in 1-100000000"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pipelineWithComponent("c", nil)
			if tc.upsert != 0 {
				p.Spec.Gateway.UpsertMaxKeys = &tc.upsert
			}
			if tc.pending != 0 {
				p.Spec.Gateway.MaxPendingDeleteKeys = &tc.pending
			}
			var got []string
			for _, f := range gatewayFindings(ValidateTyped(p, nil, nil, tc.limits)) {
				if f.Severity != severityError {
					t.Errorf("severity = %q, want error: %+v", f.Severity, f)
				}
				got = append(got, f.Path+": "+f.Message)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("findings = %q\nwant %q", got, tc.want)
			}
		})
	}
}

// TestPolicy_GatewayBounds exercises the gateway-bounds rules (RFC 026 §4.6)
// through ValidateTyped's pol wiring: a nil policy disables all bound checks, a
// zero bound is "no bound on that knob", and a set knob over a non-zero bound
// yields an error finding.
func TestPolicy_GatewayBounds(t *testing.T) {
	const mib int64 = 1024 * 1024
	const gib = 1024 * mib
	tests := []struct {
		name      string
		pol       *Policy
		gw        datupletv1.GatewaySpec
		wantCount int
	}{
		{
			name:      "nil policy ignores gateway knobs",
			pol:       nil,
			gw:        datupletv1.GatewaySpec{ChunkSize: 999 * gib, TargetFileSize: 999 * gib},
			wantCount: 0,
		},
		{
			name:      "chunkSize over bound",
			pol:       &Policy{Gateway: GatewayBounds{MaxChunkSize: 512 * mib}},
			gw:        datupletv1.GatewaySpec{ChunkSize: 1 * gib},
			wantCount: 1,
		},
		{
			name:      "chunkSize under bound",
			pol:       &Policy{Gateway: GatewayBounds{MaxChunkSize: 512 * mib}},
			gw:        datupletv1.GatewaySpec{ChunkSize: 256 * mib},
			wantCount: 0,
		},
		{
			name:      "zero bound disables check",
			pol:       &Policy{Gateway: GatewayBounds{MaxChunkSize: 0}},
			gw:        datupletv1.GatewaySpec{ChunkSize: 999 * gib},
			wantCount: 0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := pipelineWithComponent("c", nil)
			p.Spec.Gateway = tc.gw
			findings := ValidateTyped(p, nil, tc.pol, nil)
			gw := gatewayFindings(findings)
			if len(gw) != tc.wantCount {
				t.Fatalf("want %d gateway findings, got %d: %+v", tc.wantCount, len(gw), gw)
			}
			for _, f := range gw {
				if f.Severity != severityError {
					t.Fatalf("want severity %q, got %+v", severityError, f)
				}
			}
		})
	}

	// Only the findings of the policy are marked, and the JSON does not show it.
	p := pipelineWithComponent("c", nil)
	p.Spec.Gateway = datupletv1.GatewaySpec{ChunkSize: 200, TargetFileSize: 200, BufferSize: 1, UpsertMaxKeys: new(int64(11))}
	findings := ValidateTyped(p, nil, &Policy{Gateway: GatewayBounds{MaxChunkSize: 100, MaxTargetFileSize: 100}},
		&Limits{UpsertMaxKeys: 10, MaxPendingDeleteKeys: 10})
	got := map[string]bool{}
	for _, f := range gatewayFindings(findings) {
		got[f.Path] = f.OverPolicy
	}
	want := map[string]bool{"gateway.chunkSize": true, "gateway.targetFileSize": true, "gateway.bufferSize": false, "gateway.upsertMaxKeys": false}
	if !maps.Equal(got, want) {
		t.Errorf("OverPolicy by path = %v, want %v", got, want)
	}
	raw, err := json.Marshal(Finding{Path: "p", Message: "m", Severity: severityError, OverPolicy: true})
	if err != nil || string(raw) != `{"path":"p","message":"m","severity":"error"}` {
		t.Errorf("JSON = %s, %v", raw, err)
	}
}
