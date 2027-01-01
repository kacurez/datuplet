package charttmpl

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
)

// refused renders chart with args and wants an error holding want.
func refused(t *testing.T, chart, want string, args ...string) {
	t.Helper()
	out, err := exec.Command(helmOrSkip(t, chart),
		append([]string{"template", filepath.Join(chartsDir(t), chart)}, args...)...).CombinedOutput()
	// helm prints the error with its quotes escaped or not, by version.
	if err == nil || !strings.Contains(strings.ReplaceAll(string(out), `\"`, `"`), want) {
		t.Errorf("%v: want a render error containing %q, got err=%v\n%.2000s", args, want, err, out)
	}
}

func TestRefusedURLCredentialsQueryAndFragment(t *testing.T) {
	urls := []struct {
		value, suffix string
		base          []string
	}{
		{"external.openfga.httpUrl", "", externalOpenFGA},
		{"external.openfga.grpcUrl", "", externalOpenFGA},
		{"external.lakekeeper.url", "/catalog", bothExternal},
	}
	for _, u := range urls {
		for bad, want := range map[string]string{
			"https://user:pw@host":    " must not contain credentials (user:password@host)",
			"https://user@host:8080":  " must not contain credentials (user:password@host)",
			"HTTP://:pw@host":         " must not contain credentials (user:password@host)",
			"https://host?token=abc":  " must not contain a query string or a fragment",
			"https://host/base#frag":  " must not contain a query string or a fragment",
			"https://host/catalog?x=": " must not contain a query string or a fragment",
		} {
			refused(t, "datuplet", u.value+want,
				append(slices.Clone(u.base), "--set-string", u.value+"="+bad+u.suffix)...)
		}
		// An @ in the path is not userinfo.
		render(t, "datuplet", append(slices.Clone(u.base), "--set", u.value+"=https://host/a@b"+u.suffix)...)
	}
}

func TestRefusedBundledSettings(t *testing.T) {
	const preshared = "openfga.authn.method must be preshared"
	const engine = "openfga.datastore.engine must be postgres"
	const migration = "openfga.datastore.migrationType must be initContainer"
	const store = "platform.openfgaStoreName must not be empty"
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"authn none":                 {[]string{"--set", "openfga.authn.method=none"}, preshared},
		"authn oidc":                 {[]string{"--set", "openfga.authn.method=oidc"}, preshared},
		"authn null":                 {[]string{"--set", "openfga.authn.method=null"}, preshared},
		"engine memory":              {[]string{"--set", "openfga.datastore.engine=memory"}, engine},
		"engine mysql":               {[]string{"--set", "openfga.datastore.engine=mysql"}, engine},
		"migration job":              {[]string{"--set", "openfga.datastore.migrationType=job"}, migration},
		"migration unset":            {[]string{"--set", "openfga.datastore.migrationType=null"}, migration},
		"store empty":                {[]string{"--set", "platform.openfgaStoreName="}, store},
		"store blank":                {[]string{"--set-string", "platform.openfgaStoreName= "}, store},
		"store null":                 {[]string{"--set", "platform.openfgaStoreName=null"}, store},
		"store empty, OpenFGA ext":   {append(slices.Clone(externalOpenFGA), "--set", "platform.openfgaStoreName="), store},
		"store empty, both external": {append(slices.Clone(bothExternal), "--set", "platform.openfgaStoreName="), store},
	} {
		t.Run(name, func(t *testing.T) { refused(t, "datuplet", tc.want, tc.args...) })
	}
	// The subchart's settings do not matter with an external OpenFGA.
	render(t, "datuplet", append(slices.Clone(externalOpenFGA), "--set", "openfga.datastore.engine=memory")...)
}

func TestDevBundleSwitchIsABoolean(t *testing.T) {
	for _, args := range [][]string{
		{"--set-string", "objectStore.enabled=false"},
		{"--set-string", "objectStore.enabled=true"},
		{"--set", "objectStore.enabled=null"},
		{"--set", "objectStore.enabled=0"},
	} {
		refused(t, "datuplet-dev", "objectStore.enabled must be true or false", args...)
	}
	render(t, "datuplet-dev", "--set", "objectStore.enabled=false")
}

// The values files the repo installs with pass every check.
func TestShippedValuesRender(t *testing.T) {
	tests := filepath.Join(chartsDir(t), "..", "tests")
	render(t, "datuplet")
	render(t, "datuplet-dev")
	render(t, "datuplet-dev", "-f", filepath.Join(tests, "e2e", "values-dev.yaml"))
	for _, f := range []string{
		filepath.Join(tests, "e2e", "values-datuplet.yaml"),
		filepath.Join(tests, "local", "values-local-datuplet.yaml"),
	} {
		render(t, "datuplet", "-f", devValuesForDatuplet(t), "-f", f)
	}
}

var checksumRe = regexp.MustCompile(`"datuplet.io/config-checksum":"([0-9a-f]{64})"`)

// restartChecksum renders the chart and returns what the restart hook writes,
// after checking that it is the checksum of the lakekeeper-config Secret's data.
func restartChecksum(t *testing.T, args ...string) string {
	t.Helper()
	docs := render(t, "datuplet", args...)
	var script string
	for _, j := range ofKind[batchv1.Job](t, docs, "Job") {
		if j.Name == "lakekeeper-restart" {
			script = j.Spec.Template.Spec.Containers[0].Args[0]
		}
	}
	m := checksumRe.FindStringSubmatch(script)
	if m == nil {
		t.Fatalf("no checksum in the lakekeeper-restart Job: %q", script)
	}
	for _, s := range ofKind[corev1.Secret](t, docs, "Secret") {
		if s.Name != "lakekeeper-config" {
			continue
		}
		raw, err := json.Marshal(s.StringData)
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(raw); hex.EncodeToString(sum[:]) != m[1] {
			t.Errorf("checksum %s is not that of %s", m[1], raw)
		}
		return m[1]
	}
	t.Fatal("no lakekeeper-config Secret")
	return ""
}

func TestLakekeeperRestartsWhenItsConfigChanges(t *testing.T) {
	base := restartChecksum(t)
	if again := restartChecksum(t, "--set", "pipelineApi.replicas=3"); again != base {
		t.Errorf("an unrelated value changes the checksum: %s, %s", base, again)
	}
	for _, set := range []string{
		"platform.openfgaStoreName=other",
		"platform.enableGcpSystemCredentials=true",
		"pipelineApi.publicUrl=https://datuplet.example.com",
	} {
		if restartChecksum(t, "--set", set) == base {
			t.Errorf("%s does not change the checksum", set)
		}
	}
	external := restartChecksum(t, externalOpenFGA...)
	if moved := restartChecksum(t, append(slices.Clone(externalOpenFGA), "--set", "external.openfga.grpcUrl=https://other")...); moved == external {
		t.Error("external.openfga.grpcUrl does not change the checksum")
	}

	// Only after an upgrade or a rollback, and only for the one Deployment.
	docs := render(t, "datuplet")
	seen := 0
	for _, doc := range docs {
		if !strings.Contains(doc, "name: lakekeeper-restart\n") {
			continue
		}
		seen++
		mustContain(t, "hook", doc, `"helm.sh/hook": post-upgrade,post-rollback`)
	}
	if seen != 4 {
		t.Errorf("%d lakekeeper-restart objects, want ServiceAccount, Role, RoleBinding and Job", seen)
	}
	for _, r := range ofKind[rbacv1.Role](t, docs, "Role") {
		if r.Name != "lakekeeper-restart" {
			continue
		}
		want := []rbacv1.PolicyRule{{APIGroups: []string{"apps"}, Resources: []string{"deployments"},
			ResourceNames: []string{"lakekeeper"}, Verbs: []string{"get", "list", "watch", "patch"}}}
		if len(r.Rules) != 1 || !slices.Equal(r.Rules[0].Verbs, want[0].Verbs) ||
			!slices.Equal(r.Rules[0].Resources, want[0].Resources) || !slices.Equal(r.Rules[0].ResourceNames, want[0].ResourceNames) {
			t.Errorf("rules = %+v, want %+v", r.Rules, want)
		}
	}
	if _, ok := pods(t, render(t, "datuplet", bothExternal...))["Job/lakekeeper-restart"]; ok {
		t.Error("restart hook rendered without a bundled Lakekeeper")
	}
}

// notes renders NOTES.txt. helm template leaves that file out, so it is rendered
// as a ConfigMap value of a throwaway chart holding datuplet's values.
func notes(t *testing.T, args ...string) string {
	t.Helper()
	dir := t.TempDir()
	read := func(name string) string {
		raw, err := os.ReadFile(filepath.Join(chartDir(t), name))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	for name, content := range map[string]string{
		"Chart.yaml":          "apiVersion: v2\nname: notes\nversion: 0.0.0\n",
		"values.yaml":         read("values.yaml"),
		"templates/_n.tpl":    `{{- define "notes" -}}` + read("templates/NOTES.txt") + `{{- end -}}`,
		"templates/notes.yml": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: notes}\ndata:\n  notes: {{ include \"notes\" . | quote }}\n",
	} {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	out, err := exec.Command(helmOrSkip(t, "datuplet"),
		append([]string{"template", "datuplet", dir, "--namespace", "ns"}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, out)
	}
	_, doc, _ := strings.Cut(string(out), "\n---\n"+"# Source: notes/templates/notes.yml\n")
	if doc == "" {
		doc = string(out)
	}
	return decode[corev1.ConfigMap](t, doc).Data["notes"]
}

func TestNotesFollowTheService(t *testing.T) {
	const forward = "kubectl port-forward -n ns service/pipeline-api 8081:8081"
	register := []string{"./scripts/register.sh --namespace ns", "datuplet-dev", "--s3-endpoint"}
	nodePort := notes(t, "--set", "pipelineApi.service.nodePort=30999")
	mustContain(t, "NodePort", nodePort, append(register, "NodePort 30999", "http://localhost:30999/ui/")...)
	clusterIP := notes(t, "--set", "pipelineApi.service.type=ClusterIP")
	mustContain(t, "ClusterIP", clusterIP, append(register, forward)...)
	balancer := notes(t, "--set", "pipelineApi.service.type=LoadBalancer")
	mustContain(t, "LoadBalancer", balancer, "kubectl get service -n ns pipeline-api")
	for what, text := range map[string]string{"ClusterIP": clusterIP, "LoadBalancer": balancer} {
		if strings.Contains(text, "NodePort") || strings.Contains(text, "30081") {
			t.Errorf("%s advertises a NodePort:\n%s", what, text)
		}
	}
}
