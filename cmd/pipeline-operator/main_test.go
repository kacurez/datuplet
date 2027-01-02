package main

import (
	"os"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestLoadRuntimeTolerationsEmptyEnv(t *testing.T) {
	os.Unsetenv("DATUPLET_RUN_TOLERATIONS_JSON")
	got, err := loadRuntimeTolerations()
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatalf("got %v, want nil", got)
	}
}

func TestLoadRuntimeTolerationsHappy(t *testing.T) {
	t.Setenv("DATUPLET_RUN_TOLERATIONS_JSON",
		`[{"key":"kubernetes.io/arch","operator":"Equal","value":"arm64","effect":"NoSchedule"}]`)
	got, err := loadRuntimeTolerations()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("len = %d", len(got))
	}
	if got[0].Key != "kubernetes.io/arch" {
		t.Fatalf("key = %q", got[0].Key)
	}
}

func TestLoadRuntimeTolerationsInvalidJSON(t *testing.T) {
	t.Setenv("DATUPLET_RUN_TOLERATIONS_JSON", `not-json`)
	_, err := loadRuntimeTolerations()
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestLoadRuntimeTolerationsRejectsUnknownField(t *testing.T) {
	t.Setenv("DATUPLET_RUN_TOLERATIONS_JSON",
		`[{"key":"k","Effekt":"NoSchedule"}]`) // typo: Effekt
	_, err := loadRuntimeTolerations()
	if err == nil {
		t.Fatal("expected unknown-field error")
	}
}

func TestValidateTolerationEachBranch(t *testing.T) {
	cases := []struct {
		name string
		tol  corev1.Toleration
		ok   bool
	}{
		{"OK Equal", corev1.Toleration{Key: "k", Operator: "Equal", Value: "v", Effect: "NoSchedule"}, true},
		{"OK Exists", corev1.Toleration{Key: "k", Operator: "Exists", Effect: "NoSchedule"}, true},
		{"bad operator", corev1.Toleration{Operator: "Nope"}, false},
		{"bad effect", corev1.Toleration{Operator: "Exists", Effect: "Bogus"}, false},
		{"Exists with value", corev1.Toleration{Operator: "Exists", Value: "x"}, false},
		{"Equal with empty key", corev1.Toleration{Operator: "Equal", Key: ""}, false},
		{"tolerationSeconds with wrong effect", corev1.Toleration{Operator: "Exists", Effect: "NoSchedule", TolerationSeconds: int64Ptr(60)}, false},
	}
	for _, c := range cases {
		err := validateToleration(c.tol)
		if c.ok && err != nil {
			t.Errorf("%s: unexpected error %v", c.name, err)
		}
		if !c.ok && err == nil {
			t.Errorf("%s: expected error", c.name)
		}
	}
}

func int64Ptr(v int64) *int64 { return &v }

func TestGatewayLimitsFromEnv(t *testing.T) {
	const (
		keys    = "DATUPLET_GATEWAY_UPSERT_MAX_KEYS"
		pending = "DATUPLET_GATEWAY_MAX_PENDING_DELETE_KEYS"
		read    = "DATUPLET_GATEWAY_DELETED_KEY_BYTES"
		compact = "DATUPLET_GATEWAY_COMPACT_DELETED_KEY_BYTES"
		timeout = "DATUPLET_GATEWAY_COMMIT_TIMEOUT"
	)
	for name, tc := range map[string]struct {
		env     map[string]string
		want    []corev1.EnvVar
		refused string
	}{
		"none": {},
		"all, in a fixed order": {
			env:  map[string]string{timeout: "10m", compact: "2147483648", read: "1073741824", pending: "4000000", keys: "3000000"},
			want: []corev1.EnvVar{{Name: keys, Value: "3000000"}, {Name: pending, Value: "4000000"}, {Name: read, Value: "1073741824"}, {Name: compact, Value: "2147483648"}, {Name: timeout, Value: "10m"}},
		},
		"only the set ones": {env: map[string]string{pending: "7"}, want: []corev1.EnvVar{{Name: pending, Value: "7"}}},
		"invalid keys":      {env: map[string]string{keys: "0"}, refused: keys},
		"invalid pending":   {env: map[string]string{keys: "5", pending: "2e+06"}, refused: pending},
		"invalid read":      {env: map[string]string{read: "1GiB"}, refused: read},
		"invalid compact":   {env: map[string]string{compact: "1"}, refused: compact},
		"invalid timeout":   {env: map[string]string{timeout: "2h"}, refused: timeout},
	} {
		t.Run(name, func(t *testing.T) {
			for _, k := range []string{keys, pending, read, compact, timeout} {
				t.Setenv(k, tc.env[k])
			}
			got, err := gatewayLimitsFromEnv()
			if tc.refused != "" {
				if err == nil || !strings.Contains(err.Error(), tc.refused+"=") {
					t.Fatalf("error = %v, want one that names %s", err, tc.refused)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}
