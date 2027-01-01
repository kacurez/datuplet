// Package register runs scripts/register.sh against a stub kubectl whose
// Deployment and Service come from `helm template` of the datuplet chart, and
// asserts what the script would exec and apply.
//
// The stub is this test binary: TestMain acts as kubectl when stubDir is set.
// Like tests/charttmpl, the tests skip without helm or the built subcharts,
// except in CI, where both are failures.
package register

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/jsonpath"
	"sigs.k8s.io/yaml"
)

const (
	stubDir = "REGISTER_STUB_DIR"
	// Sentinels that must not show up where they can be read back.
	adminPassword = `pw-"sentinel"\1`
	s3AccessKey   = "s3-access-sentinel"
	s3SecretKey   = "s3-secret-sentinel"
)

func TestMain(m *testing.M) {
	if dir := os.Getenv(stubDir); dir != "" {
		if err := stubKubectl(dir, os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, "stub kubectl:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// call is one recorded mutating or exec'ing kubectl invocation.
type call struct {
	Args  []string
	Stdin string
}

func record(dir string, args []string, stdin []byte) error {
	f, err := os.OpenFile(filepath.Join(dir, "calls"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewEncoder(f).Encode(call{Args: args, Stdin: string(stdin)})
}

func flagValue(args []string, prefix string) string {
	for _, a := range args {
		if v, ok := strings.CutPrefix(a, prefix); ok {
			return v
		}
	}
	return ""
}

func stubKubectl(dir string, args []string) error {
	joined := strings.Join(args, " ")
	switch {
	case strings.HasPrefix(joined, "get deployment ") || strings.HasPrefix(joined, "get service "):
		raw, err := os.ReadFile(filepath.Join(dir, args[1]+".json"))
		if err != nil {
			return fmt.Errorf("%ss %q not found", args[1], "pipeline-api")
		}
		if strings.HasSuffix(joined, " -o name") {
			fmt.Println(args[1] + "/pipeline-api")
			return nil
		}
		tmpl := flagValue(args, "jsonpath=")
		var obj any
		if err := json.Unmarshal(raw, &obj); err != nil {
			return err
		}
		jp := jsonpath.New("q").AllowMissingKeys(true)
		if err := jp.Parse(tmpl); err != nil {
			return fmt.Errorf("jsonpath %s: %w", tmpl, err)
		}
		return jp.Execute(os.Stdout, obj)
	case strings.HasPrefix(joined, "get pods "):
		fmt.Print("pipeline-api-0")
		return nil
	case strings.HasPrefix(joined, "get secret ") && slices.Contains(args, "minio"):
		v := s3AccessKey
		if strings.Contains(joined, "rootPassword") {
			v = s3SecretKey
		}
		fmt.Print(base64.StdEncoding.EncodeToString([]byte(v)))
		return nil
	case strings.HasPrefix(joined, "exec "):
		if err := record(dir, args, nil); err != nil {
			return err
		}
		return authzResult(args)
	case strings.HasPrefix(joined, "create job ") && slices.Contains(args, "--dry-run=client"):
		job := batchv1.Job{
			TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
			ObjectMeta: metav1.ObjectMeta{Name: args[4]},
		}
		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever
		job.Spec.Template.Spec.Containers = []corev1.Container{{
			Name:    args[4],
			Image:   flagValue(args, "--image="),
			Command: args[slices.Index(args, "--")+1:],
		}}
		return json.NewEncoder(os.Stdout).Encode(job)
	case strings.HasPrefix(joined, "patch --local -f - -o json --type=json "):
		return jsonPatchAdd(flagValue(args, "-p="))
	case strings.HasPrefix(joined, "create -n "):
		in, err := io.ReadAll(os.Stdin)
		if err != nil {
			return err
		}
		return record(dir, args, in)
	case strings.HasPrefix(joined, "wait job "), strings.HasPrefix(joined, "delete secret "):
		return record(dir, args, nil)
	case strings.HasPrefix(joined, "get job "):
		if os.Getenv("REGISTER_STUB_AUTHZ_FAILS") != "" {
			fmt.Print("Failed")
		} else {
			fmt.Print("Complete")
		}
		return nil
	case strings.HasPrefix(joined, "logs "):
		return nil
	}
	return fmt.Errorf("unexpected call: %s", joined)
}

func authzResult(args []string) error {
	if os.Getenv("REGISTER_STUB_AUTHZ_FAILS") != "" && slices.Contains(args, "sh") {
		return fmt.Errorf("not ready")
	}
	return nil
}

// jsonPatchAdd applies the "add" operations of an RFC 6902 patch to stdin.
func jsonPatchAdd(patch string) error {
	var doc map[string]any
	if err := json.NewDecoder(os.Stdin).Decode(&doc); err != nil {
		return err
	}
	var ops []struct {
		Op, Path string
		Value    any
	}
	if err := json.Unmarshal([]byte(patch), &ops); err != nil {
		return fmt.Errorf("patch %s: %w", patch, err)
	}
	for _, op := range ops {
		if op.Op != "add" {
			return fmt.Errorf("unsupported op %q", op.Op)
		}
		keys := strings.Split(strings.TrimPrefix(op.Path, "/"), "/")
		var node any = doc
		for _, k := range keys[:len(keys)-1] {
			switch n := node.(type) {
			case map[string]any:
				node = n[k]
			case []any:
				i, err := strconv.Atoi(k)
				if err != nil || i >= len(n) {
					return fmt.Errorf("bad index in %s", op.Path)
				}
				node = n[i]
			}
		}
		parent, ok := node.(map[string]any)
		if !ok {
			return fmt.Errorf("no parent for %s", op.Path)
		}
		parent[keys[len(keys)-1]] = op.Value
	}
	return json.NewEncoder(os.Stdout).Encode(doc)
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func helmOrSkip(t *testing.T) string {
	t.Helper()
	skip := func(msg string) {
		if os.Getenv("CI") != "" {
			t.Fatal(msg)
		}
		t.Skip(msg)
	}
	helm, err := exec.LookPath("helm")
	if err != nil {
		skip("helm not on PATH")
	}
	for _, sub := range []string{"openfga", "lakekeeper"} {
		if m, _ := filepath.Glob(filepath.Join(repoRoot(t), "charts/datuplet/charts", sub+"-*.tgz")); len(m) == 0 {
			skip("subchart " + sub + " not built — run `helm dependency build charts/datuplet`")
		}
	}
	return helm
}

const namespace = "ns"

type mode struct {
	sets []string

	catalog, openfga                          string
	dbSecret, fgaSecret, signingSecret, keyID string
	pullSecret                                string
	bundledFGA, bundledLakekeeper             bool
}

var modes = map[string]mode{
	"bundled": {
		catalog:  "http://lakekeeper.ns.svc.cluster.local:8181",
		openfga:  "http://openfga.ns.svc.cluster.local:8080",
		dbSecret: "datuplet-pg-pipeline-api", fgaSecret: "openfga-api-key",
		signingSecret: "signing-key", keyID: "key-1",
		bundledFGA: true, bundledLakekeeper: true,
	},
	"external OpenFGA": {
		sets: []string{
			"--set", "openfga.enabled=false",
			"--set", "external.openfga.httpUrl=https://fga.example.com",
			"--set", "external.openfga.grpcUrl=https://fga-grpc.example.com:443",
			"--set-json", "lakekeeper.catalog.dbMigrations.extraInitContainers=[]",
			"--set", "global.datuplet.openfga.apiKeySecret=my-fga-key",
			"--set", "postgres.pipelineApi.existingSecret=my-db",
			"--set", "pipelineApi.signingKey.existingSecret=my-signing",
			"--set", "pipelineApi.signingKey.keyId=my-kid",
		},
		catalog:  "http://lakekeeper.ns.svc.cluster.local:8181",
		openfga:  "https://fga.example.com",
		dbSecret: "my-db", fgaSecret: "my-fga-key",
		signingSecret: "my-signing", keyID: "my-kid",
		bundledLakekeeper: true,
	},
	"both external": {
		sets: []string{
			"--set", "openfga.enabled=false",
			"--set", "lakekeeper.enabled=false",
			"--set", "external.openfga.httpUrl=https://fga.example.com",
			"--set", "external.lakekeeper.url=https://lk.example.com/prefix/catalog",
			"--set", "global.datuplet.openfga.apiKeySecret=my-fga-key",
			"--set", "image.pullSecrets[0]=my-pull",
			"--set", "tolerations[0].key=arch",
			"--set", "tolerations[0].operator=Exists",
		},
		catalog:  "https://lk.example.com/prefix",
		openfga:  "https://fga.example.com",
		dbSecret: "datuplet-pg-pipeline-api", fgaSecret: "my-fga-key",
		signingSecret: "signing-key", keyID: "key-1",
		pullSecret: "my-pull",
	},
}

type fixture struct {
	dir        string
	deployment appsv1.Deployment
	// openfgaIngress is nil when the chart renders no policy.
	openfgaIngress *networkingv1.NetworkPolicy
}

// render writes the stub's fixtures from a helm template of the whole chart.
func render(t *testing.T, m mode) fixture {
	t.Helper()
	helm := helmOrSkip(t)
	args := append([]string{"template", "datuplet", filepath.Join(repoRoot(t), "charts/datuplet"), "--namespace", namespace}, m.sets...)
	out, err := exec.Command(helm, args...).Output()
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, exitStderr(err))
	}
	f := fixture{dir: t.TempDir()}
	for _, doc := range strings.Split(string(out), "\n---") {
		var head struct {
			Kind     string
			Metadata struct{ Name string }
		}
		if err := yaml.Unmarshal([]byte(doc), &head); err != nil {
			t.Fatalf("%v\n%s", err, doc)
		}
		var file string
		switch head.Kind + "/" + head.Metadata.Name {
		case "Deployment/pipeline-api":
			file = "deployment.json"
			if err := yaml.Unmarshal([]byte(doc), &f.deployment); err != nil {
				t.Fatal(err)
			}
		case "Service/pipeline-api":
			file = "service.json"
		case "NetworkPolicy/openfga-ingress":
			if err := yaml.Unmarshal([]byte(doc), &f.openfgaIngress); err != nil {
				t.Fatal(err)
			}
			continue
		default:
			continue
		}
		j, err := yaml.YAMLToJSON([]byte(doc))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(f.dir, file), j, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func exitStderr(err error) string {
	if ee, ok := err.(*exec.ExitError); ok {
		return string(ee.Stderr)
	}
	return ""
}

// register runs the script with the stub as kubectl.
func register(t *testing.T, dir string, env []string, args ...string) (string, []call, error) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.Symlink(self, filepath.Join(bin, "kubectl")); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(filepath.Join(dir, "calls"))
	cmd := exec.Command("bash", append([]string{filepath.Join(repoRoot(t), "scripts/register.sh"),
		"--namespace", namespace, "--admin-email", "a@example.com", "--admin-password", adminPassword}, args...)...)
	cmd.Env = append(os.Environ(), stubDir+"="+dir, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	cmd.Env = append(cmd.Env, env...)
	out, runErr := cmd.CombinedOutput()

	var calls []call
	raw, err := os.ReadFile(filepath.Join(dir, "calls"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for dec := json.NewDecoder(strings.NewReader(string(raw))); dec.More(); {
		var c call
		if err := dec.Decode(&c); err != nil {
			t.Fatal(err)
		}
		calls = append(calls, c)
	}
	return string(out), calls, runErr
}

var subcommands = []string{"lakekeeper-bootstrap", "create-user", "create-project", "attach-warehouse", "grant"}

// checkArgs asserts the endpoints one admin subcommand is given.
func checkArgs(t *testing.T, m mode, sub string, args []string) {
	t.Helper()
	if sub == "create-user" {
		return
	}
	if got := flagValue(args, "--lakekeeper-url="); got != m.catalog {
		t.Errorf("%s: --lakekeeper-url=%q, want %q", sub, got, m.catalog)
	}
	if got := flagValue(args, "--signing-key-file="); got != "/var/run/secrets/datuplet-signing-key/signing-key.pem" {
		t.Errorf("%s: --signing-key-file=%q", sub, got)
	}
	// lakekeeper-bootstrap has no such flag: it reads OPENFGA_URL.
	want := m.openfga
	if sub == "lakekeeper-bootstrap" {
		want = ""
	}
	if got := flagValue(args, "--openfga-url="); got != want {
		t.Errorf("%s: --openfga-url=%q, want %q", sub, got, want)
	}
}

func noSecrets(t *testing.T, what, text string) {
	t.Helper()
	for _, s := range []string{adminPassword, "sentinel", base64.StdEncoding.EncodeToString([]byte(adminPassword))} {
		if strings.Contains(text, s) {
			t.Errorf("%s holds a secret value (%q):\n%s", what, s, text)
		}
	}
}

func TestExecMode(t *testing.T) {
	for name, m := range modes {
		t.Run(name, func(t *testing.T) {
			f := render(t, m)
			out, calls, err := register(t, f.dir, nil, "--mode", "exec")
			if err != nil {
				t.Fatalf("register.sh: %v\n%s", err, out)
			}
			noSecrets(t, "stdout", out)
			var ran []string
			for _, c := range calls {
				if c.Args[0] != "exec" {
					t.Errorf("exec mode changes the cluster: %v", c.Args)
					continue
				}
				i := slices.Index(c.Args, "admin")
				if i < 0 {
					continue // the authz wait
				}
				ran = append(ran, c.Args[i+1])
				checkArgs(t, m, c.Args[i+1], c.Args)
			}
			if !slices.Equal(ran, subcommands) {
				t.Errorf("ran %v, want %v\n%s", ran, subcommands, out)
			}
		})
	}
}

func envByName(c corev1.Container) map[string]corev1.EnvVar {
	env := map[string]corev1.EnvVar{}
	for _, e := range c.Env {
		env[e.Name] = e
	}
	return env
}

func secretRef(e corev1.EnvVar) string {
	if e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil {
		return ""
	}
	return e.ValueFrom.SecretKeyRef.Name + "/" + e.ValueFrom.SecretKeyRef.Key
}

// admitted reports whether some peer of the policy selects a Pod with labels.
func admitted(t *testing.T, p *networkingv1.NetworkPolicy, labels map[string]string) bool {
	t.Helper()
	for _, rule := range p.Spec.Ingress {
	peer:
		for _, from := range rule.From {
			if from.PodSelector == nil || len(from.PodSelector.MatchExpressions) > 0 {
				t.Fatalf("unhandled peer %+v", from)
			}
			for k, v := range from.PodSelector.MatchLabels {
				if labels[k] != v {
					continue peer
				}
			}
			return true
		}
	}
	return false
}

func TestJobMode(t *testing.T) {
	for name, m := range modes {
		t.Run(name, func(t *testing.T) {
			f := render(t, m)
			if (f.openfgaIngress != nil) != m.bundledFGA {
				t.Fatalf("openfga-ingress rendered: %v", f.openfgaIngress != nil)
			}
			out, calls, err := register(t, f.dir, nil, "--mode", "job")
			if err != nil {
				t.Fatalf("register.sh: %v\n%s", err, out)
			}
			noSecrets(t, "stdout", out)

			var jobs []batchv1.Job
			var creds corev1.Secret
			deleted := ""
			for _, c := range calls {
				switch {
				case c.Args[0] == "delete":
					deleted = c.Args[4]
				case c.Args[0] == "exec":
					t.Errorf("job mode execs: %v", c.Args)
				case c.Args[0] != "create":
				case strings.Contains(c.Stdin, `"kind":"Secret"`):
					if err := json.Unmarshal([]byte(c.Stdin), &creds); err != nil {
						t.Fatalf("%v\n%s", err, c.Stdin)
					}
				default:
					noSecrets(t, "Job manifest", c.Stdin)
					var job batchv1.Job
					if err := json.Unmarshal([]byte(c.Stdin), &job); err != nil {
						t.Fatalf("%v\n%s", err, c.Stdin)
					}
					jobs = append(jobs, job)
				}
			}
			if got := string(creds.Data["admin-password"]); got != adminPassword {
				t.Errorf("Secret admin-password = %q", got)
			}
			if string(creds.Data["s3-access-key"]) != s3AccessKey || string(creds.Data["s3-secret-key"]) != s3SecretKey {
				t.Errorf("Secret S3 keys = %q", creds.Data)
			}
			if deleted == "" || deleted != creds.Name {
				t.Errorf("Secret %q not deleted (deleted %q)", creds.Name, deleted)
			}
			if len(jobs) != 1+len(subcommands) {
				t.Fatalf("%d Jobs\n%s", len(jobs), out)
			}

			image := f.deployment.Spec.Template.Spec.Containers[0].Image
			var ran []string
			for _, job := range jobs {
				pod := job.Spec.Template
				c := pod.Spec.Containers[0]
				if c.Image != image || c.ImagePullPolicy != corev1.PullIfNotPresent {
					t.Errorf("%s: image %q %q", job.Name, c.Image, c.ImagePullPolicy)
				}
				if f.openfgaIngress != nil && !admitted(t, f.openfgaIngress, pod.Labels) {
					t.Errorf("%s: openfga-ingress does not admit labels %v", job.Name, pod.Labels)
				}
				if pod.Labels["app.kubernetes.io/name"] != "datuplet-register" {
					t.Errorf("%s: labels %v", job.Name, pod.Labels)
				}
				var pull string
				for _, s := range pod.Spec.ImagePullSecrets {
					pull = s.Name
				}
				if pull != m.pullSecret || len(pod.Spec.Tolerations) != len(f.deployment.Spec.Template.Spec.Tolerations) {
					t.Errorf("%s: pull secret %q, tolerations %v", job.Name, pull, pod.Spec.Tolerations)
				}

				i := slices.Index(c.Command, "admin")
				if i < 0 {
					if job.Spec.BackoffLimit == nil || job.Spec.ActiveDeadlineSeconds == nil {
						t.Errorf("%s: authz wait is unbounded", job.Name)
					}
					continue
				}
				sub := c.Command[i+1]
				ran = append(ran, sub)
				checkArgs(t, m, sub, c.Command)

				env := envByName(c)
				for n, want := range map[string]string{
					"DATABASE_URL":    m.dbSecret + "/uri",
					"OPENFGA_API_KEY": m.fgaSecret + "/keys",
				} {
					if got := secretRef(env[n]); got != want {
						t.Errorf("%s: %s from %q, want %q", sub, n, got, want)
					}
				}
				for n, want := range map[string]string{
					"OPENFGA_URL":           m.openfga,
					"OPENFGA_STORE_NAME":    "datuplet",
					"OPENFGA_MODEL_VERSION": "4.15",
					"SIGNING_KEY_ID":        m.keyID,
					"SIGNING_KEY_FILE":      "/var/run/secrets/datuplet-signing-key/signing-key.pem",
				} {
					if got := env[n].Value; got != want {
						t.Errorf("%s: %s=%q, want %q", sub, n, got, want)
					}
				}
				if v := pod.Spec.Volumes; len(v) != 1 || v[0].Secret == nil || v[0].Secret.SecretName != m.signingSecret {
					t.Errorf("%s: volumes %+v, want Secret %s", sub, v, m.signingSecret)
				}
				// Every $(VAR) in the command is filled from the script's Secret.
				for _, arg := range c.Command {
					_, ref, ok := strings.Cut(arg, "=$(")
					if !ok {
						continue
					}
					e := env[strings.TrimSuffix(ref, ")")]
					if !strings.HasPrefix(secretRef(e), creds.Name+"/") {
						t.Errorf("%s: %s is not filled from Secret %s", sub, arg, creds.Name)
						continue
					}
					if _, ok := creds.Data[e.ValueFrom.SecretKeyRef.Key]; !ok {
						t.Errorf("%s: Secret has no key %s", sub, e.ValueFrom.SecretKeyRef.Key)
					}
				}
				if sub == "create-user" && flagValue(c.Command, "--password=") != "$(REGISTER_ADMIN_PASSWORD)" {
					t.Errorf("create-user: %v", c.Command)
				}
			}
			if !slices.Equal(ran, subcommands) {
				t.Errorf("ran %v, want %v", ran, subcommands)
			}
		})
	}
}

func TestDryRunChangesNothing(t *testing.T) {
	for name, m := range modes {
		for _, how := range []string{"exec", "job"} {
			t.Run(name+"/"+how, func(t *testing.T) {
				f := render(t, m)
				out, calls, err := register(t, f.dir, nil, "--mode", how, "--dry-run")
				if err != nil {
					t.Fatalf("register.sh: %v\n%s", err, out)
				}
				noSecrets(t, "stdout", out)
				if len(calls) != 0 {
					t.Errorf("dry run called %v", calls)
				}
				if !strings.Contains(out, "--lakekeeper-url="+m.catalog+" ") {
					t.Errorf("no Lakekeeper URL in:\n%s", out)
				}
			})
		}
	}
}

func TestAuthzHintNamesWhatExists(t *testing.T) {
	for name, m := range modes {
		for _, how := range []string{"exec", "job"} {
			t.Run(name+"/"+how, func(t *testing.T) {
				f := render(t, m)
				out, _, err := register(t, f.dir, []string{"REGISTER_STUB_AUTHZ_FAILS=1"}, "--mode", how)
				if err == nil {
					t.Fatalf("register.sh passed\n%s", out)
				}
				if strings.Contains(out, "lakekeeper-db-migration") != m.bundledLakekeeper ||
					strings.Contains(out, "Lakekeeper is external") == m.bundledLakekeeper {
					t.Errorf("wrong hint:\n%s", out)
				}
			})
		}
	}
}

func TestIncompleteDeployment(t *testing.T) {
	t.Run("no Deployment", func(t *testing.T) {
		out, calls, err := register(t, t.TempDir(), nil)
		if err == nil || len(calls) != 0 || !strings.Contains(out, "cannot read Deployment pipeline-api in namespace ns") {
			t.Errorf("err=%v calls=%v\n%s", err, calls, out)
		}
	})
	t.Run("missing env", func(t *testing.T) {
		f := render(t, modes["bundled"])
		path := filepath.Join(f.dir, "deployment.json")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(strings.Replace(string(raw), `"OPENFGA_URL"`, `"OTHER"`, 1)), 0o600); err != nil {
			t.Fatal(err)
		}
		out, calls, err := register(t, f.dir, nil)
		if err == nil || len(calls) != 0 || !strings.Contains(out, "has no env OPENFGA_URL") {
			t.Errorf("err=%v calls=%v\n%s", err, calls, out)
		}
	})
}
