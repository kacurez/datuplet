package charttmpl

import (
	"maps"
	"os/exec"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const noOpenFGAWait = "lakekeeper.catalog.dbMigrations.extraInitContainers=[]"

var (
	externalOpenFGA = []string{
		"--set", "openfga.enabled=false",
		"--set", "external.openfga.httpUrl=https://fga.example.com",
		"--set", "external.openfga.grpcUrl=https://fga-grpc.example.com:443",
		"--set", "global.datuplet.openfga.apiKeySecret=my-key",
		"--set-json", noOpenFGAWait,
	}
	bothExternal = []string{
		"--set", "openfga.enabled=false",
		"--set", "lakekeeper.enabled=false",
		"--set", "external.openfga.httpUrl=https://fga.example.com",
		"--set", "external.lakekeeper.url=https://lk.example.com/catalog",
		"--set", "global.datuplet.openfga.apiKeySecret=my-key",
	}
)

func env(t *testing.T, c corev1.Container, name string) string {
	t.Helper()
	for _, e := range c.Env {
		if e.Name == name {
			return e.Value
		}
	}
	t.Errorf("container %s has no env %s", c.Name, name)
	return ""
}

// firstArgs returns the first argument of every call to a shell function.
func firstArgs(script, function string) []string {
	var got []string
	for _, m := range regexp.MustCompile(`(?m)^\s*`+function+` "([^"]+)" `).FindAllStringSubmatch(script, -1) {
		got = append(got, m[1])
	}
	return got
}

func TestBundledAndExternalModes(t *testing.T) {
	ownWorkloads := []string{
		"CronJob/pipeline-api-reaper",
		"Deployment/app-worker", "Deployment/pipeline-api", "Deployment/pipeline-observer",
		"Deployment/pipeline-operator", "Deployment/query-worker",
		"Job/keygen", "Job/pipeline-api-migrate", "Job/prerequisite-check",
	}
	ownPolicies := []string{"app-worker", "pipeline-observer-egress", "query-worker"}
	const bundledCatalog = "http://lakekeeper.ns.svc.cluster.local:8181/catalog"

	for name, tc := range map[string]struct {
		args             []string
		workloads        []string // besides ownWorkloads
		policies         []string // besides ownPolicies
		serviceAccounts  []string
		openfgaURL       string
		catalogURL       string
		apiKeySecret     string
		lakekeeperFGA    string // gRPC endpoint in lakekeeper-config; "" when there is none
		migrationInits   []string
		generated        []string
		prerequisites    []string
		lakekeeperEgress bool
	}{
		"all bundled": {
			args:             []string{"--set", "platform.openfgaStoreName=my-store"},
			workloads:        []string{"Deployment/lakekeeper", "Deployment/openfga", "Job/lakekeeper-db-migration-1", "Job/lakekeeper-restart"},
			policies:         []string{"openfga-ingress"},
			serviceAccounts:  []string{"lakekeeper", "openfga"},
			openfgaURL:       "http://openfga.ns.svc.cluster.local:8080",
			catalogURL:       bundledCatalog,
			apiKeySecret:     "openfga-api-key",
			lakekeeperFGA:    "http://openfga.ns.svc.cluster.local:8081",
			migrationInits:   []string{"wait-for-openfga", "check-db"},
			generated:        []string{"signing-key", "datuplet-app-worker", "openfga-api-key"},
			prerequisites:    []string{"datuplet-pg-pipeline-api", "datuplet-pg-openfga", "datuplet-pg-lakekeeper"},
			lakekeeperEgress: true,
		},
		"external OpenFGA": {
			args:             append([]string{"--set", "platform.openfgaStoreName=my-store"}, externalOpenFGA...),
			workloads:        []string{"Deployment/lakekeeper", "Job/lakekeeper-db-migration-1", "Job/lakekeeper-restart"},
			serviceAccounts:  []string{"lakekeeper"},
			openfgaURL:       "https://fga.example.com",
			catalogURL:       bundledCatalog,
			apiKeySecret:     "my-key",
			lakekeeperFGA:    "https://fga-grpc.example.com:443",
			migrationInits:   []string{"check-db"},
			generated:        []string{"signing-key", "datuplet-app-worker"},
			prerequisites:    []string{"datuplet-pg-pipeline-api", "my-key", "datuplet-pg-lakekeeper"},
			lakekeeperEgress: true,
		},
		"both external": {
			args:          append([]string{"--set", "platform.openfgaStoreName=my-store"}, bothExternal...),
			openfgaURL:    "https://fga.example.com",
			catalogURL:    "https://lk.example.com/catalog",
			apiKeySecret:  "my-key",
			generated:     []string{"signing-key", "datuplet-app-worker"},
			prerequisites: []string{"datuplet-pg-pipeline-api", "my-key"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			docs := render(t, "datuplet", tc.args...)
			got := pods(t, docs)

			want := slices.Sorted(slices.Values(slices.Concat(ownWorkloads, tc.workloads)))
			// Bare Pods are subchart `helm test` hooks; pods() does not list them.
			if workloads := slices.Sorted(maps.Keys(got)); !slices.Equal(workloads, want) {
				t.Errorf("workloads = %v, want %v", workloads, want)
			}

			var policies []string
			for _, np := range ofKind[networkingv1.NetworkPolicy](t, docs, "NetworkPolicy") {
				policies = append(policies, np.Name)
			}
			slices.Sort(policies)
			if want := slices.Sorted(slices.Values(slices.Concat(ownPolicies, tc.policies))); !slices.Equal(policies, want) {
				t.Errorf("NetworkPolicies = %v, want %v", policies, want)
			}

			var accounts []string
			for _, sa := range ofKind[corev1.ServiceAccount](t, docs, "ServiceAccount") {
				if sa.Name == "lakekeeper" || sa.Name == "openfga" {
					accounts = append(accounts, sa.Name)
				}
			}
			slices.Sort(accounts)
			if !slices.Equal(accounts, tc.serviceAccounts) {
				t.Errorf("ServiceAccounts = %v, want %v", accounts, tc.serviceAccounts)
			}

			for owner, container := range map[string]string{
				"Deployment/pipeline-api":     "pipeline-api",
				"CronJob/pipeline-api-reaper": "reap",
			} {
				c := got[owner].container(t, container)
				if url := env(t, c, "OPENFGA_URL"); url != tc.openfgaURL {
					t.Errorf("%s: OPENFGA_URL = %q, want %q", owner, url, tc.openfgaURL)
				}
				if store := env(t, c, "OPENFGA_STORE_NAME"); store != "my-store" {
					t.Errorf("%s: OPENFGA_STORE_NAME = %q, want my-store", owner, store)
				}
				assertSecretEnv(t, owner, c, "OPENFGA_API_KEY", tc.apiKeySecret, "keys")
			}
			for _, consumer := range []struct{ owner, container, env string }{
				{"Deployment/pipeline-api", "pipeline-api", "DATUPLET_LAKEKEEPER_URL"},
				{"Deployment/query-worker", "query-worker", "DATUPLET_LAKEKEEPER_URL"},
				{"Deployment/pipeline-operator", "operator", "LAKEKEEPER_URL"},
			} {
				if url := env(t, got[consumer.owner].container(t, consumer.container), consumer.env); url != tc.catalogURL {
					t.Errorf("%s: %s = %q, want %q", consumer.owner, consumer.env, url, tc.catalogURL)
				}
			}

			var config map[string]string
			for _, s := range ofKind[corev1.Secret](t, docs, "Secret") {
				if s.Name == "lakekeeper-config" {
					config = s.StringData
				}
			}
			var wantConfig map[string]string
			if tc.lakekeeperFGA != "" {
				wantConfig = map[string]string{
					"LAKEKEEPER__OPENFGA__ENDPOINT":         tc.lakekeeperFGA,
					"LAKEKEEPER__OPENFGA__STORE_NAME":       "my-store",
					"LAKEKEEPER__OPENID_PROVIDER_URI":       "http://pipeline-api.ns.svc.cluster.local:8081",
					"LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS": "datuplet-api",
					"LAKEKEEPER__OPENID_AUDIENCE":           "datuplet-catalog",
				}
			}
			if !reflect.DeepEqual(config, wantConfig) {
				t.Errorf("lakekeeper-config = %v, want %v", config, wantConfig)
			}

			if migration, ok := got["Job/lakekeeper-db-migration-1"]; ok {
				var inits []string
				for _, c := range migration.spec.InitContainers {
					inits = append(inits, c.Name)
				}
				if !slices.Equal(inits, tc.migrationInits) {
					t.Errorf("migration init containers = %v, want %v", inits, tc.migrationInits)
				}
				assertSecretEnv(t, "migration", migration.container(t, "migration"), "LAKEKEEPER__OPENFGA__API_KEY", tc.apiKeySecret, "keys")
			}

			if s := firstArgs(got["Job/keygen"].container(t, "apply").Args[0], "create_secret"); !slices.Equal(s, tc.generated) {
				t.Errorf("keygen creates %v, want %v", s, tc.generated)
			}
			check := got["Job/prerequisite-check"].container(t, "check").Args[0]
			if s := firstArgs(check, "check"); !slices.Equal(s, tc.prerequisites) {
				t.Errorf("prerequisite-check checks %v, want %v", s, tc.prerequisites)
			}
			if tc.apiKeySecret == "my-key" {
				mustContain(t, "prerequisite-check", check, `check "my-key" keys global.datuplet.openfga.apiKeySecret `)
			}

			wantCatalogRules := 0
			if tc.lakekeeperEgress {
				wantCatalogRules = 1
			}
			if rules := rulesForPort(egress(t, docs, "query-worker"), 8181); len(rules) != wantCatalogRules {
				t.Errorf("query-worker rules for the bundled Lakekeeper = %+v, want %d", rules, wantCatalogRules)
			}

			if tc.catalogURL != bundledCatalog && strings.Contains(strings.Join(docs, "\n"), "lakekeeper.ns.svc") {
				t.Error("the in-cluster Lakekeeper address is still rendered")
			}
			if tc.openfgaURL == "https://fga.example.com" && strings.Contains(strings.Join(docs, "\n"), "http://openfga.") {
				t.Error("the in-cluster OpenFGA address is still rendered")
			}
		})
	}
}

// Like objectStoreEgress, catalogEgress is closed when empty: the worker runs
// user SQL. Only DNS and pipeline-api remain. The whole rule set is compared,
// so that no other rule can open the policy.
func TestQueryWorkerExternalCatalogEgress(t *testing.T) {
	port := func(protocol corev1.Protocol, n int) networkingv1.NetworkPolicyPort {
		p := intstr.FromInt(n)
		return networkingv1.NetworkPolicyPort{Protocol: &protocol, Port: &p}
	}
	podsNamed := func(name string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{
			"app.kubernetes.io/part-of": "datuplet", "app.kubernetes.io/name": name,
		}}
	}
	dns := networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"}},
			PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}},
		}},
		Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolUDP, 53), port(corev1.ProtocolTCP, 53)},
	}
	pipelineAPI := networkingv1.NetworkPolicyEgressRule{
		To:    []networkingv1.NetworkPolicyPeer{{PodSelector: podsNamed("pipeline-api")}},
		Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolTCP, 8081)},
	}
	lakekeeper := networkingv1.NetworkPolicyEgressRule{
		To:    []networkingv1.NetworkPolicyPeer{{PodSelector: podsNamed("lakekeeper")}},
		Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolTCP, 8181)},
	}
	external := networkingv1.NetworkPolicyEgressRule{
		To:    []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "203.0.113.20/32"}}},
		Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolTCP, 443)},
	}

	rule := `networkPolicy.catalogEgress=[{"to":[{"ipBlock":{"cidr":"203.0.113.20/32"}}],"ports":[{"protocol":"TCP","port":443}]}]`
	for name, tc := range map[string]struct {
		args []string
		want []networkingv1.NetworkPolicyEgressRule
	}{
		"external, empty catalogEgress": {bothExternal, []networkingv1.NetworkPolicyEgressRule{dns, pipelineAPI}},
		"external with catalogEgress": {
			append([]string{"--set-json", rule}, bothExternal...),
			[]networkingv1.NetworkPolicyEgressRule{dns, external, pipelineAPI},
		},
		"bundled, catalogEgress not read": {[]string{"--set-json", rule}, []networkingv1.NetworkPolicyEgressRule{dns, lakekeeper, pipelineAPI}},
	} {
		t.Run(name, func(t *testing.T) {
			if rules := egress(t, render(t, "datuplet", tc.args...), "query-worker"); !reflect.DeepEqual(rules, tc.want) {
				t.Errorf("query-worker egress = %+v, want %+v", rules, tc.want)
			}
		})
	}
}

func TestWorkloadIdentityOnlyForBundledLakekeeper(t *testing.T) {
	for _, sa := range ofKind[metav1.PartialObjectMetadata](t, render(t, "datuplet", append([]string{
		"--set", "workloadIdentity.enabled=true", "--set", "workloadIdentity.gcpServiceAccount=a@b.iam.gserviceaccount.com",
	}, bothExternal...)...), "ServiceAccount") {
		if sa.Name == "lakekeeper" {
			t.Error("Lakekeeper ServiceAccount rendered although lakekeeper.enabled=false")
		}
	}
}

func TestRefusedModes(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"OpenFGA off without httpUrl": {
			[]string{"--set", "openfga.enabled=false", "--set", "external.openfga.grpcUrl=https://g", "--set-json", noOpenFGAWait},
			"requires external.openfga.httpUrl",
		},
		"OpenFGA off, Lakekeeper on, without grpcUrl": {
			[]string{"--set", "openfga.enabled=false", "--set", "external.openfga.httpUrl=https://h", "--set-json", noOpenFGAWait},
			"requires external.openfga.grpcUrl",
		},
		"OpenFGA off, migration still waits for the bundled one": {
			[]string{"--set", "openfga.enabled=false", "--set", "external.openfga.httpUrl=https://h", "--set", "external.openfga.grpcUrl=https://g"},
			"requires lakekeeper.catalog.dbMigrations.extraInitContainers without wait-for-openfga",
		},
		"both off without httpUrl": {
			[]string{"--set", "openfga.enabled=false", "--set", "lakekeeper.enabled=false", "--set", "external.lakekeeper.url=https://l/catalog"},
			"requires external.openfga.httpUrl",
		},
		"Lakekeeper off without url": {
			[]string{"--set", "openfga.enabled=false", "--set", "lakekeeper.enabled=false", "--set", "external.openfga.httpUrl=https://h"},
			"requires external.lakekeeper.url",
		},
		"Lakekeeper url without /catalog": {
			append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=https://l"),
			"external.lakekeeper.url must end in /catalog",
		},
		"Lakekeeper off with OpenFGA on": {
			[]string{"--set", "lakekeeper.enabled=false", "--set", "external.lakekeeper.url=https://l/catalog"},
			"lakekeeper.enabled=false requires openfga.enabled=false",
		},
		"OpenFGA httpUrl with the bundled one": {
			[]string{"--set", "external.openfga.httpUrl=https://h"},
			"used only with openfga.enabled=false",
		},
		"OpenFGA grpcUrl with the bundled one": {
			[]string{"--set", "external.openfga.grpcUrl=https://g"},
			"used only with openfga.enabled=false",
		},
		"Lakekeeper url with the bundled one": {
			[]string{"--set", "external.lakekeeper.url=https://l/catalog"},
			"used only with lakekeeper.enabled=false",
		},
		"openfga enabled null": {
			[]string{"--set", "openfga.enabled=null"},
			"openfga.enabled must be true or false",
		},
		"openfga enabled empty": {
			[]string{"--set", "openfga.enabled="},
			// The openfga subchart's values schema refuses it before validate.yaml.
			"Expected: boolean, given: string",
		},
		"lakekeeper enabled null": {
			[]string{"--set", "lakekeeper.enabled=null"},
			"lakekeeper.enabled must be true or false",
		},
		"lakekeeper enabled empty": {
			[]string{"--set", "lakekeeper.enabled="},
			"lakekeeper.enabled must be true or false",
		},
		"storeName": {
			[]string{"--set", "external.openfga.storeName=x"},
			"platform.openfgaStoreName",
		},
		"storeName with external OpenFGA": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.storeName=x"),
			"external.openfga.storeName does not exist",
		},
		"empty OpenFGA key Secret, external": {
			append(slices.Clone(externalOpenFGA), "--set", "global.datuplet.openfga.apiKeySecret="),
			"global.datuplet.openfga.apiKeySecret must name a Secret",
		},
		"blank OpenFGA key Secret, both external": {
			append(slices.Clone(bothExternal), "--set-string", "global.datuplet.openfga.apiKeySecret= "),
			"global.datuplet.openfga.apiKeySecret must name a Secret",
		},
		"Secret name postgres.pipelineApi.existingSecret": {
			[]string{"--set-string", "postgres.pipelineApi.existingSecret=x$(id)"},
			"postgres.pipelineApi.existingSecret: ",
		},
		"Secret name openfga.datastore.uriSecret": {
			[]string{"--set-string", "openfga.datastore.uriSecret=x$(id)"},
			"openfga.datastore.uriSecret: ",
		},
		"Secret name global.datuplet.postgres.lakekeeperSecret": {
			[]string{"--set-string", "global.datuplet.postgres.lakekeeperSecret=x$(id)"},
			"global.datuplet.postgres.lakekeeperSecret: ",
		},
		"Secret name global.datuplet.openfga.apiKeySecret": {
			// External: bundled, keygen's check that the two names match fires too.
			append(slices.Clone(externalOpenFGA), "--set-string", "global.datuplet.openfga.apiKeySecret=x$(id)"),
			"global.datuplet.openfga.apiKeySecret: ",
		},
		"Secret name pipelineApi.signingKey.existingSecret": {
			[]string{"--set-string", "pipelineApi.signingKey.existingSecret=x$(id)"},
			"pipelineApi.signingKey.existingSecret: ",
		},
		"Secret name pipelineOperator.gatewayInstrumentation.profiling.auth.existingSecret": {
			[]string{"--set-string", "pipelineOperator.gatewayInstrumentation.profiling.auth.existingSecret=x$(id)"},
			"pipelineOperator.gatewayInstrumentation.profiling.auth.existingSecret: ",
		},
		"Secret name appWorker.ingress.tls.secretName": {
			[]string{"--set-string", "appWorker.ingress.tls.secretName=x$(id)"},
			"appWorker.ingress.tls.secretName: ",
		},
		"Secret name image.pullSecrets[0]": {
			[]string{"--set-string", "image.pullSecrets[0]=x$(id)"},
			"image.pullSecrets[0]: ",
		},
		"Secret name upper case": {
			[]string{"--set", "postgres.pipelineApi.existingSecret=My_Secret"},
			"is not a valid Secret name",
		},
		"Secret name too long": {
			[]string{"--set", "postgres.pipelineApi.existingSecret=" + strings.Repeat("a", 254)},
			"is not a valid Secret name",
		},
		"Lakekeeper url /catalog": {
			append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=/catalog"),
			"external.lakekeeper.url must be http:// or https:// and a host",
		},
		"Lakekeeper url lk:8181/catalog": {
			append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=lk:8181/catalog"),
			"external.lakekeeper.url must be http:// or https:// and a host",
		},
		"Lakekeeper url ftp://lk/catalog": {
			append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=ftp://lk/catalog"),
			"external.lakekeeper.url must be http:// or https:// and a host",
		},
		"Lakekeeper url http:///catalog": {
			append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=http:///catalog"),
			"external.lakekeeper.url must be http:// or https:// and a host",
		},
		"Lakekeeper url http://:8181/catalog": {
			append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=http://:8181/catalog"),
			"external.lakekeeper.url must be http:// or https:// and a host",
		},
		"OpenFGA httpUrl fga:8080": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.httpUrl=fga:8080"),
			"external.openfga.httpUrl must be http:// or https:// and a host",
		},
		"OpenFGA httpUrl //fga": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.httpUrl=//fga"),
			"external.openfga.httpUrl must be http:// or https:// and a host",
		},
		"OpenFGA httpUrl https://": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.httpUrl=https://"),
			"external.openfga.httpUrl must be http:// or https:// and a host",
		},
		"OpenFGA httpUrl http://:8081": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.httpUrl=http://:8081"),
			"external.openfga.httpUrl must be http:// or https:// and a host",
		},
		"OpenFGA grpcUrl fga:8080": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.grpcUrl=fga:8080"),
			"external.openfga.grpcUrl must be http:// or https:// and a host",
		},
		"OpenFGA grpcUrl //fga": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.grpcUrl=//fga"),
			"external.openfga.grpcUrl must be http:// or https:// and a host",
		},
		"OpenFGA grpcUrl https://": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.grpcUrl=https://"),
			"external.openfga.grpcUrl must be http:// or https:// and a host",
		},
		"OpenFGA grpcUrl http://:8081": {
			append(slices.Clone(externalOpenFGA), "--set", "external.openfga.grpcUrl=http://:8081"),
			"external.openfga.grpcUrl must be http:// or https:// and a host",
		},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := exec.Command(helmOrSkip(t, "datuplet"),
				append([]string{"template", chartDir(t)}, tc.args...)...).CombinedOutput()
			if err == nil || !strings.Contains(string(out), tc.want) {
				t.Errorf("want a render error containing %q, got err=%v\n%.2000s", tc.want, err, out)
			}
		})
	}
}

func TestAcceptedExternalURLs(t *testing.T) {
	for _, url := range []string{"http://fga", "http://fga.ns.svc:8081", "https://fga.example.com:443/base", "http://10.0.0.1:8080", "http://[fd00::1]:8080",
		"HTTPS://fga.example.com", "http://[fe80::1%25eth0]:8080"} {
		render(t, "datuplet", append(slices.Clone(externalOpenFGA),
			"--set", "external.openfga.httpUrl="+url, "--set", "external.openfga.grpcUrl="+url)...)
		render(t, "datuplet", append(slices.Clone(bothExternal),
			"--set", "external.lakekeeper.url="+url+"/catalog")...)
	}
}

// A refused URL may hold credentials, so the error names the value and never
// prints it.
func TestRefusedURLIsNotPrinted(t *testing.T) {
	for _, args := range [][]string{
		append(slices.Clone(bothExternal), "--set", "external.openfga.httpUrl=https://admin:s3cretpw@fga:badport"),
		append(slices.Clone(externalOpenFGA), "--set", "external.openfga.grpcUrl=https://admin:s3cretpw@fga:badport"),
		append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=https://admin:s3cretpw@lk:badport/catalog"),
		append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=https://admin:s3cretpw@lk/nope"),
		append(slices.Clone(externalOpenFGA), "--set", "external.openfga.httpUrl=https://admin:s3cretpw@fga.example.com"),
		append(slices.Clone(externalOpenFGA), "--set", "external.openfga.grpcUrl=https://admin:s3cretpw@fga.example.com"),
		append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=https://admin:s3cretpw@lk.example.com/catalog"),
		append(slices.Clone(externalOpenFGA), "--set", "external.openfga.httpUrl=https://fga.example.com?key=s3cretpw"),
		append(slices.Clone(bothExternal), "--set", "external.lakekeeper.url=https://lk.example.com/catalog#s3cretpw"),
	} {
		out, err := exec.Command(helmOrSkip(t, "datuplet"),
			append([]string{"template", chartDir(t)}, args...)...).CombinedOutput()
		if err == nil {
			t.Errorf("%v rendered, want a refusal", args[len(args)-1])
		}
		if strings.Contains(string(out), "s3cretpw") {
			t.Errorf("the refusal prints the password:\n%.1000s", out)
		}
	}
}
