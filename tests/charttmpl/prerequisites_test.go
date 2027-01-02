package charttmpl

import (
	"maps"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/yaml"
)

// pod is one rendered pod template, keyed by its owner as "Kind/name".
type pod struct {
	labels map[string]string
	spec   corev1.PodSpec
}

func (p pod) container(t *testing.T, name string) corev1.Container {
	t.Helper()
	for _, c := range slices.Concat(p.spec.InitContainers, p.spec.Containers) {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no container %q", name)
	return corev1.Container{}
}

// render templates a whole chart and returns its manifests.
func render(t *testing.T, chart string, args ...string) []string {
	t.Helper()
	out, err := exec.Command(helmOrSkip(t, chart),
		append([]string{"template", chart, filepath.Join(chartsDir(t), chart), "--namespace", "ns"}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("helm template %s failed: %v\n%s", chart, err, out)
	}
	return strings.Split("\n"+string(out), "\n---\n")
}

func decode[T any](t *testing.T, doc string) T {
	t.Helper()
	var v T
	if err := yaml.Unmarshal([]byte(doc), &v); err != nil {
		t.Fatalf("%v\n%s", err, doc)
	}
	return v
}

// ofKind decodes the manifests of one kind.
func ofKind[T any](t *testing.T, docs []string, kind string) []T {
	t.Helper()
	var got []T
	for _, doc := range docs {
		if decode[metav1.TypeMeta](t, doc).Kind == kind {
			got = append(got, decode[T](t, doc))
		}
	}
	return got
}

func pods(t *testing.T, docs []string) map[string]pod {
	t.Helper()
	got := map[string]pod{}
	for _, doc := range docs {
		meta := decode[metav1.PartialObjectMetadata](t, doc)
		var tmpl corev1.PodTemplateSpec
		switch meta.Kind {
		case "Deployment":
			tmpl = decode[appsv1.Deployment](t, doc).Spec.Template
		case "StatefulSet":
			tmpl = decode[appsv1.StatefulSet](t, doc).Spec.Template
		case "Job":
			tmpl = decode[batchv1.Job](t, doc).Spec.Template
		case "CronJob":
			tmpl = decode[batchv1.CronJob](t, doc).Spec.JobTemplate.Spec.Template
		default:
			continue
		}
		got[meta.Kind+"/"+meta.Name] = pod{labels: tmpl.Labels, spec: tmpl.Spec}
	}
	return got
}

// assertSecretEnv asserts that env var name comes from the given Secret key and
// is set once.
func assertSecretEnv(t *testing.T, where string, c corev1.Container, name, secret, key string) {
	t.Helper()
	var found []corev1.EnvVar
	for _, e := range c.Env {
		if e.Name == name {
			found = append(found, e)
		}
	}
	if len(found) != 1 || found[0].ValueFrom == nil || found[0].ValueFrom.SecretKeyRef == nil {
		t.Errorf("%s: %s = %+v, want one secretKeyRef", where, name, found)
		return
	}
	if ref := found[0].ValueFrom.SecretKeyRef; ref.Name != secret || ref.Key != key {
		t.Errorf("%s: %s from %s/%s, want %s/%s", where, name, ref.Name, ref.Key, secret, key)
	}
}

func TestPostgresURLsComeFromSecrets(t *testing.T) {
	for name, tc := range map[string]struct {
		args                               []string
		api, openfga, lakekeeper, fgaToken string
	}{
		"defaults": {nil, "datuplet-pg-pipeline-api", "datuplet-pg-openfga", "datuplet-pg-lakekeeper", "openfga-api-key"},
		"overrides": {[]string{
			"--set", "postgres.pipelineApi.existingSecret=my-api",
			"--set", "openfga.datastore.uriSecret=my-fga",
			"--set", "global.datuplet.postgres.lakekeeperSecret=my-lk",
			"--set", "global.datuplet.openfga.apiKeySecret=my-key",
			"--set", "openfga.authn.preshared.keysSecret=my-key",
		}, "my-api", "my-fga", "my-lk", "my-key"},
	} {
		t.Run(name, func(t *testing.T) {
			got := pods(t, render(t, "datuplet", tc.args...))
			for owner, container := range map[string]string{
				"Deployment/pipeline-api":      "pipeline-api",
				"Deployment/pipeline-observer": "pipeline-observer",
				"CronJob/pipeline-api-reaper":  "reap",
				"Job/pipeline-api-migrate":     "migrate",
			} {
				assertSecretEnv(t, owner, got[owner].container(t, container), "DATABASE_URL", tc.api, "uri")
			}
			for _, container := range []string{"migrate-database", "openfga"} {
				assertSecretEnv(t, "openfga/"+container, got["Deployment/openfga"].container(t, container),
					"OPENFGA_DATASTORE_URI", tc.openfga, "uri")
			}
			for owner, containers := range map[string][]string{
				"Deployment/lakekeeper":         {"check-db", "lakekeeper"},
				"Job/lakekeeper-db-migration-1": {"check-db", "migration"},
			} {
				for _, container := range containers {
					c := got[owner].container(t, container)
					assertSecretEnv(t, owner+"/"+container, c, "LAKEKEEPER__PG_DATABASE_URL_READ", tc.lakekeeper, "uri")
					assertSecretEnv(t, owner+"/"+container, c, "LAKEKEEPER__PG_DATABASE_URL_WRITE", tc.lakekeeper, "uri")
					assertSecretEnv(t, owner+"/"+container, c, "LAKEKEEPER__OPENFGA__API_KEY", tc.fgaToken, "keys")
				}
			}
			check := got["Job/prerequisite-check"].container(t, "check").Args[0]
			mustContain(t, "prerequisite-check", check,
				`check "`+tc.api+`" uri `, `check "`+tc.openfga+`" uri `, `check "`+tc.lakekeeper+`" uri `, "docs/install.md")
		})
	}
}

func TestSigningKeyExistingSecret(t *testing.T) {
	mounted := func(p pod) string {
		for _, v := range p.spec.Volumes {
			if v.Name == "signing-key" {
				return v.Secret.SecretName
			}
		}
		return ""
	}

	got := pods(t, render(t, "datuplet"))
	if s := mounted(got["Deployment/pipeline-api"]); s != "signing-key" {
		t.Errorf("default: pipeline-api mounts %q, want signing-key", s)
	}
	mustContain(t, "default keygen", got["Job/keygen"].container(t, "apply").Args[0], `create_secret "signing-key"`)

	got = pods(t, render(t, "datuplet", "--set", "pipelineApi.signingKey.existingSecret=my-key"))
	if s := mounted(got["Deployment/pipeline-api"]); s != "my-key" {
		t.Errorf("override: pipeline-api mounts %q, want my-key", s)
	}
	keygen := got["Job/keygen"]
	if len(keygen.spec.InitContainers) != 0 || strings.Contains(keygen.container(t, "apply").Args[0], "signing-key") {
		t.Error("override: keygen still generates a signing key")
	}
	mustContain(t, "override check", got["Job/prerequisite-check"].container(t, "check").Args[0], `check "my-key" signing-key.pem `)
}

func TestKeygenOpenFGAKey(t *testing.T) {
	apply := func(args ...string) string {
		return pods(t, render(t, "datuplet", args...))["Job/keygen"].container(t, "apply").Args[0]
	}
	mustContain(t, "bundled OpenFGA", apply(), `create_secret "openfga-api-key"`)
	if script := apply(externalOpenFGA...); strings.Contains(script, "OPENFGA_API_KEY") || strings.Contains(script, "my-key") {
		t.Error("keygen generates the OpenFGA key although openfga.enabled=false")
	}

	out, err := exec.Command(helmOrSkip(t, "datuplet"), "template", chartDir(t),
		"--set", "global.datuplet.openfga.apiKeySecret=other").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "must name the same Secret") {
		t.Errorf("mismatched OpenFGA key Secret names must fail rendering, got err=%v\n%s", err, out)
	}
}

func egress(t *testing.T, docs []string, policy string) []networkingv1.NetworkPolicyEgressRule {
	t.Helper()
	for _, np := range ofKind[networkingv1.NetworkPolicy](t, docs, "NetworkPolicy") {
		if np.Name == policy {
			return np.Spec.Egress
		}
	}
	t.Fatalf("NetworkPolicy %s not rendered", policy)
	return nil
}

func rulesForPort(rules []networkingv1.NetworkPolicyEgressRule, port int) []networkingv1.NetworkPolicyEgressRule {
	var got []networkingv1.NetworkPolicyEgressRule
	for _, r := range rules {
		for _, p := range r.Ports {
			if *p.Port == intstr.FromInt(port) {
				got = append(got, r)
			}
		}
	}
	return got
}

// Without postgresEgress the observer may reach 5432 anywhere: the chart does
// not know where Postgres runs and must not block a supported install.
func TestObserverPostgresEgress(t *testing.T) {
	rules := rulesForPort(egress(t, render(t, "datuplet"), "pipeline-observer-egress"), 5432)
	if len(rules) != 1 || len(rules[0].To) != 0 {
		t.Errorf("default: want one 5432 rule to any destination, got %+v", rules)
	}

	rules = rulesForPort(egress(t, render(t, "datuplet", "--set-json",
		`networkPolicy.postgresEgress=[{"to":[{"ipBlock":{"cidr":"203.0.113.10/32"}}],"ports":[{"protocol":"TCP","port":6432}]}]`,
	), "pipeline-observer-egress"), 5432)
	if len(rules) != 0 {
		t.Errorf("postgresEgress must replace the open 5432 rule, got %+v", rules)
	}
}

// The two releases cannot see each other's values, so this is what keeps the
// dev bundle's pod labels and the egress rules it ships for datuplet in step.
func TestDevBundleEgressMatchesItsPods(t *testing.T) {
	main := render(t, "datuplet", "-f", devValuesForDatuplet(t))
	dev := pods(t, render(t, "datuplet-dev"))
	for _, tc := range []struct {
		policy, owner string
		port          int
	}{
		{"pipeline-observer-egress", "StatefulSet/datuplet-dev-postgres", 5432},
		{"query-worker", "StatefulSet/datuplet-dev-object-store", 9000},
	} {
		rules := rulesForPort(egress(t, main, tc.policy), tc.port)
		if len(rules) != 1 || len(rules[0].To) != 1 || rules[0].To[0].PodSelector == nil {
			t.Errorf("%s: want one pod-selector rule on %d, got %+v", tc.policy, tc.port, rules)
			continue
		}
		sel, err := metav1.LabelSelectorAsSelector(rules[0].To[0].PodSelector)
		if err != nil {
			t.Fatal(err)
		}
		if !sel.Matches(labels.Set(dev[tc.owner].labels)) {
			t.Errorf("%s: selector %s does not match %s labels %v", tc.policy, sel, tc.owner, dev[tc.owner].labels)
		}
	}
}

// The dev bundle must supply exactly the Secrets the datuplet chart asks for by
// default.
func TestDevBundleSuppliesPrerequisiteSecrets(t *testing.T) {
	uris := map[string]string{}
	for _, s := range ofKind[corev1.Secret](t, render(t, "datuplet-dev"), "Secret") {
		uris[s.Name] = s.StringData["uri"]
	}
	for secret, want := range map[string]string{
		"datuplet-pg-pipeline-api": "postgres://pipeline_api_user:datuplet-dev@datuplet-dev-postgres.ns.svc.cluster.local:5432/pipeline_api?sslmode=disable",
		"datuplet-pg-openfga":      "postgres://openfga_user:datuplet-dev@datuplet-dev-postgres.ns.svc.cluster.local:5432/openfga?sslmode=disable",
		"datuplet-pg-lakekeeper":   "postgres://lakekeeper_user:datuplet-dev@datuplet-dev-postgres.ns.svc.cluster.local:5432/lakekeeper?sslmode=disable",
	} {
		if uris[secret] != want {
			t.Errorf("%s uri = %q, want %q", secret, uris[secret], want)
		}
	}
}

func TestDevBundleRejectsUnsafeNames(t *testing.T) {
	for value, name := range map[string]string{
		"postgres.databases.openfga.user":        `o'brien`,
		"postgres.databases.lakekeeper.database": "lake-keeper",
		"postgres.databases.pipelineApi.user":    "1api",
		"postgres.databases.openfga.database":    strings.Repeat("a", 64),
	} {
		out, err := exec.Command(helmOrSkip(t, "datuplet-dev"), "template", filepath.Join(chartsDir(t), "datuplet-dev"),
			"--set-string", value+"="+name).CombinedOutput()
		// helm's error quotes the name as %q wrote it.
		if err == nil || !strings.Contains(string(out), value) || !strings.Contains(string(out), name) ||
			!strings.Contains(string(out), "is not a valid name") {
			t.Errorf("%s=%s: want a render error naming it, got err=%v\n%s", value, name, err, out)
		}
	}

	docs := render(t, "datuplet-dev",
		"--set-string", "postgres.databases.openfga.user=_fga2",
		"--set-string", "postgres.databases.openfga.database="+strings.Repeat("a", 63),
		"--set-string", "postgres.databases.openfga.password=p@ss w'rd+/")
	want := "postgres://_fga2:p%40ss%20w%27rd%2B%2F@datuplet-dev-postgres.ns.svc.cluster.local:5432/" + strings.Repeat("a", 63) + "?sslmode=disable"
	var uris []string
	for _, s := range ofKind[corev1.Secret](t, docs, "Secret") {
		if s.Name == "datuplet-pg-openfga" {
			uris = append(uris, s.StringData["uri"])
		}
	}
	if !slices.Equal(uris, []string{want}) {
		t.Errorf("datuplet-pg-openfga uris = %q, want one %q", uris, want)
	}
}

func TestDevBundleRefusedValues(t *testing.T) {
	const dbs = "postgres.databases."
	for name, tc := range map[string]struct{ set, want string }{
		"role postgres":        {dbs + "openfga.user=postgres", `openfga.user: "postgres" is reserved`},
		"role pg_":             {dbs + "lakekeeper.user=pg_monitor", `lakekeeper.user: "pg_monitor" is reserved`},
		"database postgres":    {dbs + "openfga.database=postgres", `openfga.database: "postgres" is reserved`},
		"database template0":   {dbs + "openfga.database=template0", `openfga.database: "template0" is reserved`},
		"database template1":   {dbs + "openfga.database=template1", `openfga.database: "template1" is reserved`},
		"same database":        {dbs + "openfga.database=pipeline_api", `are both "pipeline_api"`},
		"same role":            {dbs + "pipelineApi.user=lakekeeper_user", `are both "lakekeeper_user"`},
		"empty password":       {dbs + "openfga.password=", "postgres.databases.openfga.password must not be empty"},
		"null password":        {dbs + "lakekeeper.password=null", "postgres.databases.lakekeeper.password must not be empty"},
		"empty superuser pass": {"postgres.superuserPassword=", "postgres.superuserPassword must not be empty"},
		"short access key":     {"objectStore.accessKey=ab", "objectStore.accessKey must be at least 3"},
		"access key with a :":  {"objectStore.accessKey=user:x", "objectStore.accessKey must be at least 3"},
		"null access key":      {"objectStore.accessKey=null", "objectStore.accessKey must be at least 3"},
		"short secret key":     {"objectStore.secretKey=1234567", "objectStore.secretKey must be at least 8"},
		"empty secret key":     {"objectStore.secretKey=", "objectStore.secretKey must be at least 8"},
		"bucket name":          {"objectStore.bucket=Datuplet", `objectStore.bucket: "Datuplet" is not a valid bucket name`},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := exec.Command(helmOrSkip(t, "datuplet-dev"),
				"template", filepath.Join(chartsDir(t), "datuplet-dev"), "--set", tc.set).CombinedOutput()
			// helm prints the error with its quotes escaped or not, by version.
			if err == nil || !strings.Contains(strings.ReplaceAll(string(out), `\"`, `"`), tc.want) {
				t.Errorf("want a render error containing %q, got err=%v\n%s", tc.want, err, out)
			}
		})
	}
}

func TestDevBundleReadyOnlyAfterProvisioning(t *testing.T) {
	sidecar := pods(t, render(t, "datuplet-dev"))["StatefulSet/datuplet-dev-postgres"].container(t, "provision")
	if p := sidecar.ReadinessProbe; p == nil || p.Exec == nil || !slices.Equal(p.Exec.Command, []string{"test", "-f", "/tmp/provisioned"}) {
		t.Errorf("provision readiness probe = %+v, want a test of the marker", p)
	}
	script := sidecar.Command[len(sidecar.Command)-1]
	var at []int
	for _, step := range []string{"trap 'exit 0' INT TERM", "rm -f /tmp/provisioned", "/provision/provision.sh &", "touch /tmp/provisioned"} {
		at = append(at, strings.Index(script, step))
	}
	if at[0] < 0 || !slices.IsSorted(at) {
		t.Errorf("want traps, marker removal, provisioning, marker in that order, got %v in %q", at, script)
	}
}

// The object store is Ready once a request with its credentials finds the bucket,
// which the image creates from the ConfigMap. register.sh reads the Secret's keys.
func TestDevBundleObjectStore(t *testing.T) {
	const name = "datuplet-dev-object-store"
	docs := render(t, "datuplet-dev", "--set", "objectStore.bucket=other", "--set-string", "objectStore.secretKey=12345678")
	var secret, config map[string]string
	for _, s := range ofKind[corev1.Secret](t, docs, "Secret") {
		if s.Name == name {
			secret = s.StringData
		}
	}
	if want := map[string]string{"accessKey": "datuplet", "secretKey": "12345678", "bucket": "other"}; !maps.Equal(secret, want) {
		t.Errorf("Secret = %v, want %v", secret, want)
	}
	for _, c := range ofKind[corev1.ConfigMap](t, docs, "ConfigMap") {
		if c.Name == name {
			config = c.Data
		}
	}
	if config["buckets.json"] != `["other"]` {
		t.Errorf("buckets.json = %q", config["buckets.json"])
	}
	c := pods(t, docs)["StatefulSet/"+name].container(t, "rustfs")
	env := map[string]string{}
	for _, e := range c.Env {
		env[e.Name] = e.Value
	}
	// register.sh registers the warehouse with this region.
	if env["RUSTFS_REGION"] != "local-01" || env["BUCKET"] != "other" {
		t.Errorf("env = %v", env)
	}
	if p := c.ReadinessProbe; p == nil || p.Exec == nil || !strings.Contains(strings.Join(p.Exec.Command, " "), "$BUCKET") {
		t.Errorf("readiness probe = %+v, want a request for the bucket", p)
	}

	off := render(t, "datuplet-dev", "--set", "objectStore.enabled=false", "--set", "objectStore.accessKey=")
	if p, ok := pods(t, off)["StatefulSet/"+name]; ok {
		t.Errorf("objectStore.enabled=false renders %+v", p)
	}
}

// A Secret named like a number or a boolean must stay a string. The typed
// decoding above would coerce it back, so this walks the raw documents.
func TestSecretNamesAreStrings(t *testing.T) {
	docs := render(t, "datuplet",
		"--set-string", "postgres.pipelineApi.existingSecret=101",
		"--set-string", "openfga.datastore.uriSecret=102",
		"--set-string", "global.datuplet.postgres.lakekeeperSecret=103",
		"--set-string", "global.datuplet.openfga.apiKeySecret=true",
		"--set-string", "openfga.authn.preshared.keysSecret=true",
		"--set-string", "pipelineApi.signingKey.existingSecret=104",
		"--set-string", "appWorker.ingress.tls.secretName=105",
		"--set", "appWorker.ingress.enabled=true",
		"--set", "appWorker.ingress.host=apps.example.com",
		"--set-string", "image.pullSecrets[0]=106")
	var walk func(source string, v any)
	walk = func(source string, v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, child := range v {
				if k == "name" || k == "secretName" {
					switch child.(type) {
					case float64, bool:
						t.Errorf("%s: %s: %v is not a string", source, k, child)
					}
				}
				walk(source, child)
			}
		case []any:
			for _, child := range v {
				walk(source, child)
			}
		}
	}
	for _, doc := range docs {
		// Subcharts render their own names.
		source, _, _ := strings.Cut(strings.TrimSpace(doc), "\n")
		if strings.HasPrefix(source, "# Source: datuplet/templates/") {
			walk(source, decode[any](t, doc))
		}
	}
}

func TestOwnPodsUseImagePullSecrets(t *testing.T) {
	var own []string
	for _, doc := range render(t, "datuplet", "--set", "image.pullSecrets[0]=regcred") {
		if strings.HasPrefix(strings.TrimSpace(doc), "# Source: datuplet/templates/") {
			own = append(own, doc)
		}
	}
	got := pods(t, own)
	for _, owner := range []string{"Job/prerequisite-check", "Job/keygen", "Job/pipeline-api-migrate"} {
		if _, ok := got[owner]; !ok {
			t.Errorf("%s not rendered", owner)
		}
	}
	for owner, p := range got {
		if !slices.Equal(p.spec.ImagePullSecrets, []corev1.LocalObjectReference{{Name: "regcred"}}) {
			t.Errorf("%s: imagePullSecrets = %v, want regcred", owner, p.spec.ImagePullSecrets)
		}
	}
}
