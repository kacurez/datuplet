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
			workloads:        []string{"Deployment/lakekeeper", "Deployment/openfga", "Job/lakekeeper-db-migration-1"},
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
			workloads:        []string{"Deployment/lakekeeper", "Job/lakekeeper-db-migration-1"},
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

			if rules := rulesForPort(egress(t, docs, "query-worker"), 8181); (len(rules) == 1) != tc.lakekeeperEgress {
				t.Errorf("query-worker rules for the bundled Lakekeeper = %+v, want present: %v", rules, tc.lakekeeperEgress)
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
// user SQL. Only DNS and pipeline-api remain.
func TestQueryWorkerExternalCatalogEgress(t *testing.T) {
	if rules := egress(t, render(t, "datuplet", bothExternal...), "query-worker"); len(rules) != 2 {
		t.Errorf("empty catalogEgress: want DNS and pipeline-api only, got %+v", rules)
	}

	rule := `networkPolicy.catalogEgress=[{"to":[{"ipBlock":{"cidr":"203.0.113.20/32"}}],"ports":[{"protocol":"TCP","port":443}]}]`
	rules := rulesForPort(egress(t, render(t, "datuplet", append([]string{"--set-json", rule}, bothExternal...)...), "query-worker"), 443)
	if len(rules) != 1 || len(rules[0].To) != 1 || rules[0].To[0].IPBlock == nil || rules[0].To[0].IPBlock.CIDR != "203.0.113.20/32" {
		t.Errorf("catalogEgress not rendered as given, got %+v", rules)
	}

	rules = egress(t, render(t, "datuplet", "--set-json", rule), "query-worker")
	if len(rulesForPort(rules, 443)) != 0 || len(rulesForPort(rules, 8181)) != 1 {
		t.Errorf("bundled Lakekeeper: catalogEgress must not be read, got %+v", rules)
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
