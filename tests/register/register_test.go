// Package register runs scripts/register.sh against a stub kubectl whose
// Deployment and Service come from `helm template` of the datuplet chart, and
// asserts what the script would exec and apply.
//
// The stub is this test binary: TestMain acts as kubectl when stubDir is set.
// Like tests/charttmpl, the tests skip without helm or the built subcharts,
// except in CI, where both are failures.
package register

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/util/jsonpath"
	"sigs.k8s.io/yaml"
)

const (
	stubDir = "REGISTER_STUB_DIR"
	// stubFault is "<wait|create>:<part of the object name>:<fail|INT|TERM>".
	stubFault = "REGISTER_STUB_FAULT"
	// stubBucket is the key "bucket" of the dev object store's Secret, which has
	// none when it is empty.
	stubBucket = "REGISTER_STUB_BUCKET"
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
	case strings.HasPrefix(joined, "get pods -n "+namespace+" "):
		return getPods(dir, args[4:])
	case strings.HasPrefix(joined, "get secret ") && slices.Contains(args, "datuplet-dev-object-store"):
		v, ok := map[string]string{"{.data.accessKey}": s3AccessKey, "{.data.secretKey}": s3SecretKey,
			"{.data.bucket}": os.Getenv(stubBucket)}[flagValue(args, "jsonpath=")]
		if !ok {
			return fmt.Errorf("unexpected key in %q", joined)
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
		if err := record(dir, args, in); err != nil {
			return err
		}
		var obj struct{ Metadata struct{ Name string } }
		if err := json.Unmarshal(in, &obj); err != nil {
			return err
		}
		return fault("create", obj.Metadata.Name)
	case strings.HasPrefix(joined, "wait job "):
		if err := record(dir, args, nil); err != nil {
			return err
		}
		return fault("wait", args[4])
	case strings.HasPrefix(joined, "delete secret "), strings.HasPrefix(joined, "delete job "):
		return record(dir, args, nil)
	case strings.HasPrefix(joined, "get job "):
		if os.Getenv("REGISTER_STUB_AUTHZ_FAILS") != "" {
			fmt.Print("Failed")
		} else {
			fmt.Print("Complete")
		}
		return nil
	case strings.HasPrefix(joined, "logs "):
		return record(dir, args, nil)
	}
	return fmt.Errorf("unexpected call: %s", joined)
}

// fault fails the call, or signals the script that is waiting for it. A signalled
// create still succeeds; a signalled wait does not.
func fault(op, name string) error {
	f := strings.Split(os.Getenv(stubFault), ":")
	if len(f) != 3 || f[0] != op || !strings.Contains(name, f[1]) {
		return nil
	}
	if f[2] != "fail" {
		sig := map[string]syscall.Signal{"INT": syscall.SIGINT, "TERM": syscall.SIGTERM, "GROUPTERM": syscall.SIGTERM}[f[2]]
		script := scriptPid()
		if script <= 1 {
			return fmt.Errorf("stub: register.sh is not an ancestor")
		}
		if err := syscall.Kill(script, sig); err != nil {
			return err
		}
		if f[2] == "GROUPTERM" {
			// A signal to the process group kills a kubectl that is in it, although
			// the API server has the object by now.
			if mine, _ := syscall.Getpgid(0); mine == pgid(script) {
				return syscall.Kill(os.Getpid(), syscall.SIGKILL)
			}
		}
		if op == "create" {
			return nil
		}
	}
	return fmt.Errorf("%s %s: injected failure", op, name)
}

// getPods answers `get pods` from pods.json, applying the selectors the way the
// API server does and the template with the library kubectl uses.
func getPods(dir string, args []string) error {
	var selector, tmpl string
	var running bool
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "-l":
			i++
			selector = args[i]
		case a == "--field-selector=status.phase=Running":
			running = true
		case a == "-o":
			i++
			tmpl = strings.TrimPrefix(args[i], "jsonpath=")
		default:
			return fmt.Errorf("get pods: unexpected argument %q", a)
		}
	}
	sel, err := labels.Parse(selector)
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(dir, "pods.json"))
	if err != nil {
		return err
	}
	var pods []corev1.Pod
	if err := json.Unmarshal(raw, &pods); err != nil {
		return err
	}
	list := corev1.PodList{}
	for _, p := range pods {
		if sel.Matches(labels.Set(p.Labels)) && (!running || p.Status.Phase == corev1.PodRunning) {
			list.Items = append(list.Items, p)
		}
	}
	if raw, err = json.Marshal(list); err != nil {
		return err
	}
	var obj any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return err
	}
	jp := jsonpath.New("pods").AllowMissingKeys(true)
	if err := jp.Parse(tmpl); err != nil {
		return fmt.Errorf("jsonpath %s: %w", tmpl, err)
	}
	return jp.Execute(os.Stdout, obj)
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

	// management is the URL lakekeeper-bootstrap gets, catalog the one the
	// provisioning subcommands get.
	management, catalog, openfga              string
	dbSecret, fgaSecret, signingSecret, keyID string
	pullSecret                                string
	bundledFGA, bundledLakekeeper             bool
}

var modes = map[string]mode{
	"bundled": {
		management: "http://lakekeeper.ns.svc.cluster.local:8181",
		catalog:    "http://lakekeeper.ns.svc.cluster.local:8181/catalog",
		openfga:    "http://openfga.ns.svc.cluster.local:8080",
		dbSecret:   "datuplet-pg-pipeline-api", fgaSecret: "openfga-api-key",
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
		management: "http://lakekeeper.ns.svc.cluster.local:8181",
		catalog:    "http://lakekeeper.ns.svc.cluster.local:8181/catalog",
		openfga:    "https://fga.example.com",
		dbSecret:   "my-db", fgaSecret: "my-fga-key",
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
		management: "https://lk.example.com/prefix",
		catalog:    "https://lk.example.com/prefix/catalog",
		openfga:    "https://fga.example.com",
		dbSecret:   "datuplet-pg-pipeline-api", fgaSecret: "my-fga-key",
		signingSecret: "signing-key", keyID: "key-1",
		pullSecret: "my-pull",
	},
	"Lakekeeper behind a /catalog prefix": {
		sets: []string{
			"--set", "openfga.enabled=false",
			"--set", "lakekeeper.enabled=false",
			"--set", "external.openfga.httpUrl=https://fga.example.com",
			"--set", "external.lakekeeper.url=https://host/catalog/catalog",
		},
		management: "https://host/catalog",
		catalog:    "https://host/catalog/catalog",
		openfga:    "https://fga.example.com",
		dbSecret:   "datuplet-pg-pipeline-api", fgaSecret: "openfga-api-key",
		signingSecret: "signing-key", keyID: "key-1",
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
	var migrate batchv1.Job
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
		case "Job/pipeline-api-migrate":
			if err := yaml.Unmarshal([]byte(doc), &migrate); err != nil {
				t.Fatal(err)
			}
			continue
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
	writePods(t, f.dir, podFixtures(t, f.deployment, migrate))
	return f
}

const readyPod = "pipeline-api-ready"

// podFixtures lists, ahead of the one Pod the script may exec into, those it
// must pass over.
func podFixtures(t *testing.T, d appsv1.Deployment, migrate batchv1.Job) []corev1.Pod {
	t.Helper()
	if len(migrate.Spec.Template.Labels) == 0 {
		t.Fatal("no pipeline-api-migrate Job rendered")
	}
	pod := func(name string, podLabels map[string]string, ready corev1.ConditionStatus) corev1.Pod {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: podLabels},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
				{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: ready},
			}},
		}
	}
	jobPod := func(name, label string) corev1.Pod {
		l := map[string]string{label: migrate.Name}
		for k, v := range migrate.Spec.Template.Labels {
			l[k] = v
		}
		return pod(name, l, corev1.ConditionTrue)
	}
	replica := d.Spec.Template.Labels
	terminating := pod("pipeline-api-terminating", replica, corev1.ConditionTrue)
	terminating.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Rfc3339Copy().Time}
	return []corev1.Pod{
		jobPod("migrate-legacy-label", "job-name"),
		jobPod("migrate-prefixed-label", "batch.kubernetes.io/job-name"),
		pod("pipeline-api-not-ready", replica, corev1.ConditionFalse),
		terminating,
		pod(readyPod, replica, corev1.ConditionTrue),
	}
}

func writePods(t *testing.T, dir string, pods []corev1.Pod) {
	t.Helper()
	raw, err := json.Marshal(pods)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pods.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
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
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	_ = os.Remove(filepath.Join(dir, "script.pid"))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "script.pid"), []byte(strconv.Itoa(cmd.Process.Pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	runErr := cmd.Wait()
	out := buf.Bytes()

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
	lakekeeper := m.catalog
	if sub == "lakekeeper-bootstrap" {
		lakekeeper = m.management
	}
	if got := flagValue(args, "--lakekeeper-url="); got != lakekeeper {
		t.Errorf("%s: --lakekeeper-url=%q, want %q", sub, got, lakekeeper)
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
				container := f.deployment.Spec.Template.Spec.Containers[0].Name
				if want := []string{"exec", "-n", namespace, readyPod, "-c", container, "--"}; !slices.Equal(c.Args[:len(want)], want) {
					t.Errorf("exec %v, want %v", c.Args[:len(want)], want)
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

// The bucket of the dev object store's Secret is registered with its credentials,
// unless the user names one, be it the default one.
func TestBucket(t *testing.T) {
	f := render(t, modes["bundled"])
	keys := []string{"--s3-access-key", "a", "--s3-secret-key", "s"}
	for name, tc := range map[string]struct {
		secret string
		args   []string
		want   string
	}{
		"custom":                     {"custom", nil, "custom"},
		"flag":                       {"custom", []string{"--s3-bucket", "mine"}, "mine"},
		"flag with the default name": {"custom", []string{"--s3-bucket", "datuplet"}, "datuplet"},
		"Secret without the key":     {"", nil, "datuplet"},
		"Secret not read":            {"custom", keys, "datuplet"},
		"one credential given":       {"custom", keys[:2], "custom"},
	} {
		t.Run(name, func(t *testing.T) {
			out, calls, err := register(t, f.dir, []string{stubBucket + "=" + tc.secret}, tc.args...)
			if err != nil {
				t.Fatalf("register.sh: %v\n%s", err, out)
			}
			seen := 0
			for _, c := range calls {
				if slices.Contains(c.Args, "lakekeeper-bootstrap") || slices.Contains(c.Args, "attach-warehouse") {
					seen++
					if got := flagValue(c.Args, "--bucket="); got != tc.want {
						t.Errorf("--bucket=%q, want %q", got, tc.want)
					}
				}
			}
			if seen != 2 {
				t.Errorf("%d subcommands with a bucket, want 2\n%s", seen, out)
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
				case c.Args[0] == "delete" && c.Args[1] == "secret":
					deleted = c.Args[4]
				case c.Args[0] == "delete":
					t.Errorf("a successful run deletes %v", c.Args)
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

				if job.Spec.ActiveDeadlineSeconds == nil || job.Spec.TTLSecondsAfterFinished == nil {
					t.Errorf("%s: no deadline or TTL", job.Name)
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
				checkCredentials(t, sub, c, creds)
			}
			if !slices.Equal(ran, subcommands) {
				t.Errorf("ran %v, want %v", ran, subcommands)
			}
		})
	}
}

type credential struct{ flag, env, key string }

var (
	s3Credentials = []credential{
		{"--s3-access-key=", "REGISTER_S3_ACCESS_KEY", "s3-access-key"},
		{"--s3-secret-key=", "REGISTER_S3_SECRET_KEY", "s3-secret-key"},
	}
	credentials = map[string][]credential{
		"lakekeeper-bootstrap": s3Credentials,
		"create-user":          {{"--password=", "REGISTER_ADMIN_PASSWORD", "admin-password"}},
		"attach-warehouse":     s3Credentials,
	}
)

// checkCredentials asserts that each credential flag of one subcommand names its
// own env var, filled from its own key of the script's Secret, and that nothing
// else in the command is left for Kubernetes to expand.
func checkCredentials(t *testing.T, sub string, c corev1.Container, creds corev1.Secret) {
	t.Helper()
	env := envByName(c)
	placeholders := map[string]bool{}
	for _, cred := range credentials[sub] {
		want := cred.flag + "$(" + cred.env + ")"
		placeholders[want] = true
		if !slices.Contains(c.Command, want) {
			t.Errorf("%s: no %s in %v", sub, want, c.Command)
		}
		if got := secretRef(env[cred.env]); got != creds.Name+"/"+cred.key {
			t.Errorf("%s: %s from %q, want %s/%s", sub, cred.env, got, creds.Name, cred.key)
		}
		if _, ok := creds.Data[cred.key]; !ok {
			t.Errorf("%s: Secret has no key %s", sub, cred.key)
		}
	}
	for _, arg := range c.Command {
		if !placeholders[arg] && strings.Contains(strings.ReplaceAll(arg, "$$", ""), "$") {
			t.Errorf("%s: unescaped $ in %q", sub, arg)
		}
	}
}

// jobRun is what one run in job mode did to the cluster.
type jobRun struct {
	secrets, jobs []string // names, in the order of creation
	commands      map[string][]string
	calls         []call
}

func parseJobRun(t *testing.T, calls []call) jobRun {
	t.Helper()
	r := jobRun{commands: map[string][]string{}, calls: calls}
	for _, c := range calls {
		if c.Args[0] != "create" {
			continue
		}
		var job batchv1.Job // a Secret has the same kind and metadata fields
		if strings.Contains(c.Stdin, `"kind":"Secret"`) {
			var s corev1.Secret
			if err := json.Unmarshal([]byte(c.Stdin), &s); err != nil {
				t.Fatal(err)
			}
			r.secrets = append(r.secrets, s.Name)
			continue
		}
		if err := json.Unmarshal([]byte(c.Stdin), &job); err != nil {
			t.Fatal(err)
		}
		r.jobs = append(r.jobs, job.Name)
		command := job.Spec.Template.Spec.Containers[0].Command
		if i := slices.Index(command, "admin"); i >= 0 {
			r.commands[command[i+1]] = command
		}
	}
	return r
}

// after lists the logs and delete calls, as "<verb> <object>".
func (r jobRun) after() []string {
	var out []string
	for _, c := range r.calls {
		switch c.Args[0] {
		case "logs":
			out = append(out, "logs "+c.Args[3])
		case "delete":
			out = append(out, "delete "+c.Args[1]+"/"+c.Args[4])
		}
	}
	return out
}

// Kubernetes expands $(VAR) in a Job's command: what the user passes must not be.
func TestUserValuesAreNotExpanded(t *testing.T) {
	f := render(t, modes["bundled"])
	user := []string{"--admin-email", "$(REGISTER_ADMIN_PASSWORD)@example.com",
		"--project-name", "p-$(DATABASE_URL)", "--warehouse-name", "w$$-$(OPENFGA_API_KEY)"}
	for how, want := range map[string]map[string][]string{
		"job": {
			"lakekeeper-bootstrap": {"--warehouse-name=w$$$$-$$(OPENFGA_API_KEY)"},
			"create-user":          {"--email=$$(REGISTER_ADMIN_PASSWORD)@example.com", "--password=$(REGISTER_ADMIN_PASSWORD)"},
			"create-project":       {"--name=p-$$(DATABASE_URL)", "--creator-email=$$(REGISTER_ADMIN_PASSWORD)@example.com"},
			"attach-warehouse":     {"--project=p-$$(DATABASE_URL)", "--warehouse=w$$$$-$$(OPENFGA_API_KEY)", "--s3-access-key=$(REGISTER_S3_ACCESS_KEY)", "--s3-secret-key=$(REGISTER_S3_SECRET_KEY)"},
			"grant":                {"--user=$$(REGISTER_ADMIN_PASSWORD)@example.com", "--project=p-$$(DATABASE_URL)"},
		},
		// kubectl exec runs the arguments as they are.
		"exec": {
			"create-user": {"--email=$(REGISTER_ADMIN_PASSWORD)@example.com"},
			"grant":       {"--project=p-$(DATABASE_URL)"},
		},
	} {
		t.Run(how, func(t *testing.T) {
			out, calls, err := register(t, f.dir, nil, append([]string{"--mode", how}, user...)...)
			if err != nil {
				t.Fatalf("register.sh: %v\n%s", err, out)
			}
			got := map[string][]string{}
			if how == "job" {
				got = parseJobRun(t, calls).commands
			} else {
				for _, c := range calls {
					if i := slices.Index(c.Args, "admin"); i >= 0 {
						got[c.Args[i+1]] = c.Args
					}
				}
			}
			for sub, args := range want {
				for _, a := range args {
					if !slices.Contains(got[sub], a) {
						t.Errorf("%s: no %q in %q", sub, a, got[sub])
					}
				}
			}
		})
	}
}

func TestRunsDoNotShareNames(t *testing.T) {
	f := render(t, modes["bundled"])
	// A clock that stands still: names must not depend on when a run starts.
	clock := filepath.Join(t.TempDir(), "clock.sh")
	if err := os.WriteFile(clock, []byte("date() { echo 1000; }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	label := regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	seen := map[string]bool{}
	for range 2 {
		out, calls, err := register(t, f.dir, []string{"BASH_ENV=" + clock}, "--mode", "job")
		if err != nil {
			t.Fatalf("register.sh: %v\n%s", err, out)
		}
		r := parseJobRun(t, calls)
		names := append(r.secrets, r.jobs...)
		if len(names) != 2+len(subcommands) {
			t.Fatalf("created %v", names)
		}
		for _, n := range names {
			if !label.MatchString(n) || seen[n] {
				t.Errorf("name %q is reused or not a DNS label", n)
			}
			seen[n] = true
		}
	}
}

func TestJobCleanup(t *testing.T) {
	f := render(t, modes["bundled"])
	for _, tc := range []struct {
		name, fault string
		exit        int
		jobs        int  // Jobs created
		logs        bool // the failed Job's log is printed first
		deleteJob   bool // the last Job created is deleted
		secret      bool // the Secret is deleted
	}{
		{"first wait fails", "wait:lakekeeper-bootstrap:fail", 1, 2, true, true, true},
		{"last wait fails", "wait:register-grant:fail", 1, 6, true, true, true},
		{"INT while waiting", "wait:create-user:INT", 130, 3, false, true, true},
		{"TERM while waiting", "wait:create-user:TERM", 143, 3, false, true, true},
		{"INT while creating a Job", "create:create-project:INT", 130, 4, false, true, true},
		{"TERM while creating the Secret", "create:register-credentials:TERM", 143, 0, false, false, true},
		{"group TERM while creating the Secret", "create:register-credentials:GROUPTERM", 143, 0, false, false, true},
		{"group TERM while creating a Job", "create:create-project:GROUPTERM", 143, 4, false, true, true},
		{"Job not created", "create:create-user:fail", 1, 3, false, false, true},
		{"Secret not created", "create:register-credentials:fail", 1, 0, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, calls, err := register(t, f.dir, []string{stubFault + "=" + tc.fault}, "--mode", "job")
			var ee *exec.ExitError
			if !errors.As(err, &ee) || ee.ExitCode() != tc.exit {
				t.Errorf("exit %v, want %d\n%s", err, tc.exit, out)
			}
			noSecrets(t, "stdout", out)
			r := parseJobRun(t, calls)
			if len(r.jobs) != tc.jobs || len(r.secrets) != 1 {
				t.Fatalf("created Jobs %v, Secrets %v\n%s", r.jobs, r.secrets, out)
			}
			var want []string
			if tc.logs {
				want = append(want, "logs job/"+r.jobs[len(r.jobs)-1])
			}
			if tc.deleteJob {
				want = append(want, "delete job/"+r.jobs[len(r.jobs)-1])
			}
			if tc.secret {
				want = append(want, "delete secret/"+r.secrets[0])
			}
			if got := r.after(); !slices.Equal(got, want) {
				t.Errorf("got %v, want %v\n%s", got, want, out)
			}
			for _, c := range calls {
				if c.Args[0] == "delete" && c.Args[1] == "job" &&
					(!slices.Contains(c.Args, "--cascade=foreground") || flagValue(c.Args, "--timeout=") == "") {
					t.Errorf("Job deletion is not a bounded foreground one: %v", c.Args)
				}
			}
		})
	}
	t.Run("authz wait fails", func(t *testing.T) {
		out, calls, err := register(t, f.dir, []string{"REGISTER_STUB_AUTHZ_FAILS=1"}, "--mode", "job")
		if err == nil {
			t.Fatalf("register.sh passed\n%s", out)
		}
		r := parseJobRun(t, calls)
		want := []string{"logs job/" + r.jobs[0], "delete job/" + r.jobs[0], "delete secret/" + r.secrets[0]}
		if got := r.after(); !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	})
}

func TestNoReadyPod(t *testing.T) {
	f := render(t, modes["bundled"])
	raw, err := os.ReadFile(filepath.Join(f.dir, "pods.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pods []corev1.Pod
	if err := json.Unmarshal(raw, &pods); err != nil {
		t.Fatal(err)
	}
	writePods(t, f.dir, pods[:len(pods)-1])
	out, calls, err := register(t, f.dir, nil)
	if err == nil || len(calls) != 0 || !strings.Contains(out, "No Ready pipeline-api Pod") {
		t.Errorf("err=%v calls=%v\n%s", err, calls, out)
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
				if !strings.Contains(out, "--lakekeeper-url="+m.management+" ") {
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

// scriptPid is the register.sh process, which the test records once it has
// started it.
func scriptPid() int {
	for range 50 {
		if raw, err := os.ReadFile(filepath.Join(os.Getenv(stubDir), "script.pid")); err == nil {
			pid, _ := strconv.Atoi(string(raw))
			return pid
		}
		time.Sleep(20 * time.Millisecond)
	}
	return -1
}

func pgid(pid int) int {
	g, _ := syscall.Getpgid(pid)
	return g
}
