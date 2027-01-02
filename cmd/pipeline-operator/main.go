// Package main is the entry point for the Pipeline operator.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/datuplet/datuplet/pkg/gatewaylimits"
	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/k8s/controllers"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	// Blank-import the centralised iceberg-go IO scheme registration
	// package so this binary's `gs://` factory is the Datuplet override.
	// See pkg/datupleticeio/doc.go and RFC 019 §4.5.
	_ "github.com/datuplet/datuplet/pkg/datupleticeio"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(datupletv1.AddToScheme(scheme))
}

// envTruthy reads an env var and reports whether it parses as "yes / on".
// Accepts "1", "true", "yes", "on" (case-insensitive). Anything else (including
// unset) returns false. Mirrors the gateway-side DATUPLET_GATEWAY_DEBUG /
// DATUPLET_GATEWAY_PROFILING parsing so operators see consistent semantics.
func envTruthy(name string) bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	return v == "1" || v == "true" || v == "yes" || v == "on"
}

// loadRuntimeTolerations reads DATUPLET_RUN_TOLERATIONS_JSON from the
// environment and returns the parsed slice. Returns nil (no error) when the
// env var is unset or empty. Fails fast on invalid JSON or unknown fields so
// operator startup surfaces misconfiguration immediately.
func loadRuntimeTolerations() ([]corev1.Toleration, error) {
	raw := os.Getenv("DATUPLET_RUN_TOLERATIONS_JSON")
	if raw == "" {
		return nil, nil
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var ts []corev1.Toleration
	if err := dec.Decode(&ts); err != nil {
		return nil, fmt.Errorf("DATUPLET_RUN_TOLERATIONS_JSON: invalid JSON: %w", err)
	}
	for i, t := range ts {
		if err := validateToleration(t); err != nil {
			return nil, fmt.Errorf("DATUPLET_RUN_TOLERATIONS_JSON[%d]: %w", i, err)
		}
	}
	return ts, nil
}

// validateToleration checks that a single Toleration has a supported
// operator, effect, and the correct key/value/tolerationSeconds constraints.
func validateToleration(t corev1.Toleration) error {
	switch t.Operator {
	case "", corev1.TolerationOpEqual, corev1.TolerationOpExists:
	default:
		return fmt.Errorf("invalid operator %q (want Equal or Exists)", t.Operator)
	}
	switch t.Effect {
	case "", corev1.TaintEffectNoSchedule, corev1.TaintEffectPreferNoSchedule, corev1.TaintEffectNoExecute:
	default:
		return fmt.Errorf("invalid effect %q", t.Effect)
	}
	if t.Operator == corev1.TolerationOpExists && t.Value != "" {
		return fmt.Errorf("operator=Exists requires empty value, got %q", t.Value)
	}
	if t.Operator == corev1.TolerationOpEqual && t.Key == "" {
		return fmt.Errorf("operator=Equal requires non-empty key")
	}
	if t.TolerationSeconds != nil && t.Effect != corev1.TaintEffectNoExecute {
		return fmt.Errorf("tolerationSeconds is only valid with effect=NoExecute")
	}
	return nil
}

// gatewayLimitsFromEnv returns the gateway limits that are set in the operator's
// environment, for every gateway sidecar. An invalid one is an error that names it.
func gatewayLimitsFromEnv() ([]corev1.EnvVar, error) {
	var set []corev1.EnvVar
	for _, l := range []struct {
		env string
		err error
	}{
		{gatewaylimits.UpsertMaxKeysEnv, errOf(gatewaylimits.Keys(gatewaylimits.UpsertMaxKeysEnv))},
		{gatewaylimits.MaxPendingDeleteKeysEnv, errOf(gatewaylimits.Keys(gatewaylimits.MaxPendingDeleteKeysEnv))},
		{gatewaylimits.DeletedKeyBytesEnv, errOf(gatewaylimits.Bytes(gatewaylimits.DeletedKeyBytesEnv))},
		{gatewaylimits.CompactDeletedKeyBytesEnv, errOf(gatewaylimits.Bytes(gatewaylimits.CompactDeletedKeyBytesEnv))},
		{gatewaylimits.CommitTimeoutEnv, errOf(gatewaylimits.Duration(gatewaylimits.CommitTimeoutEnv))},
	} {
		if l.err != nil {
			return nil, l.err
		}
		if v := os.Getenv(l.env); v != "" {
			set = append(set, corev1.EnvVar{Name: l.env, Value: v})
		}
	}
	return set, nil
}

func errOf[T any](_ T, err error) error { return err }

func main() {
	var probeAddr string
	var gatewayImage string
	var lakekeeperURL string
	var pipelineAPIURL string

	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&gatewayImage, "gateway-image", "datuplet/gateway:latest", "The image to use for gateway sidecars.")
	flag.StringVar(&lakekeeperURL, "lakekeeper-url", "",
		"Catalog REST base URL injected into the Data Gateway sidecar configMap "+
			"(e.g. http://lakekeeper.lakekeeper.svc.cluster.local:8181/catalog). "+
			"Also LAKEKEEPER_URL env var.")
	flag.StringVar(&pipelineAPIURL, "pipeline-api-url", "",
		"Base URL of pipeline-api (e.g. http://pipeline-api.datuplet.svc.cluster.local:8081). "+
			"Injected into DG sidecars for JWKS-based run-token validation. "+
			"Also PIPELINE_API_URL env var.")

	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	// Env fallback: only fills in when the flag wasn't explicitly set.
	// flag.Visit enumerates flags that were set on the command line
	// (regardless of the value), which is what we want to distinguish.
	explicit := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if !explicit["lakekeeper-url"] {
		if env := os.Getenv("LAKEKEEPER_URL"); env != "" {
			lakekeeperURL = env
		}
	}
	if !explicit["pipeline-api-url"] {
		if env := os.Getenv("PIPELINE_API_URL"); env != "" {
			pipelineAPIURL = env
		}
	}
	if !explicit["gateway-image"] {
		if env := os.Getenv("GATEWAY_IMAGE"); env != "" {
			gatewayImage = env
		}
	}
	// S3_ENDPOINT / S3_BUCKET / S3_ACCESS_KEY / S3_SECRET_KEY /
	// S3_USE_PATH_STYLE are not read. Data Gateway sidecars use only
	// lakekeeper-vended STS credentials via the run-token JWT.

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	runTolerations, err := loadRuntimeTolerations()
	if err != nil {
		setupLog.Error(err, "invalid DATUPLET_RUN_TOLERATIONS_JSON")
		os.Exit(1)
	}

	gatewayLimits, err := gatewayLimitsFromEnv()
	if err != nil {
		setupLog.Error(err, "invalid gateway limit")
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		HealthProbeBindAddress: probeAddr,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// Set up Pipeline controller
	if err = (&controllers.PipelineReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "Pipeline")
		os.Exit(1)
	}

	// Set up ComponentDefinition controller (registration-time validation).
	if err = (&controllers.ComponentDefinitionReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "ComponentDefinition")
		os.Exit(1)
	}

	// Create Kubernetes clientset for pod log access
	clientset, err := kubernetes.NewForConfig(ctrl.GetConfigOrDie())
	if err != nil {
		setupLog.Error(err, "unable to create kubernetes clientset")
		os.Exit(1)
	}

	// Gateway-sidecar instrumentation; helm wires these. Off by default.
	gatewayDebug := envTruthy("DATUPLET_GATEWAY_DEBUG")
	gatewayProfiling := envTruthy("DATUPLET_GATEWAY_PROFILING")
	gatewayProfilingAddr := os.Getenv("DATUPLET_GATEWAY_PROFILING_SERVER_ADDRESS")
	gatewayProfilingUser := os.Getenv("PYROSCOPE_USERNAME")
	gatewayProfilingPass := os.Getenv("PYROSCOPE_PASSWORD")

	// Pull policy applied to per-PipelineRun runtime pods (gateway sidecar,
	// component container, commit Job). Chart wires .Values.image.pullPolicy
	// → DATUPLET_RUNTIME_PULL_POLICY so prod can flip to Always for the
	// iteration loop while kind/e2e overrides to IfNotPresent. Default
	// (env unset) is Always — handled in the reconciler's runtimePullPolicy()
	// helper; we pass whatever the env says verbatim (or zero, which the
	// helper interprets as Always).
	runtimePullPolicy := corev1.PullPolicy(os.Getenv("DATUPLET_RUNTIME_PULL_POLICY"))
	switch runtimePullPolicy {
	case "", corev1.PullAlways, corev1.PullIfNotPresent, corev1.PullNever:
		// accepted
	default:
		setupLog.Error(nil, "invalid DATUPLET_RUNTIME_PULL_POLICY", "value", string(runtimePullPolicy))
		os.Exit(1)
	}

	// Set up PipelineRun controller.
	if err = (&controllers.PipelineRunReconciler{
		Client: mgr.GetClient(),
		// Uncached reader for the managed project Secret at admission — avoids
		// a cluster-wide Secret informer; per-namespace secrets:get suffices.
		APIReader:    mgr.GetAPIReader(),
		Scheme:       mgr.GetScheme(),
		GatewayImage: gatewayImage,
		LakekeeperURL: lakekeeperURL,
		PipelineAPIURL:                pipelineAPIURL,
		Clientset:                     clientset,
		RuntimeTolerations:            runTolerations,
		GatewayDebug:                  gatewayDebug,
		GatewayProfilingEnabled:       gatewayProfiling,
		GatewayProfilingServerAddress: gatewayProfilingAddr,
		GatewayProfilingUsername:      gatewayProfilingUser,
		GatewayProfilingPassword:      gatewayProfilingPass,
		GatewayLimits:                 gatewayLimits,
		RuntimePullPolicy:             runtimePullPolicy,
		// Registry resolves component/version references at run admission
		// against cluster-scoped ComponentDefinitions via the manager cache.
		Registry: controllers.ComponentRegistry{Reader: mgr.GetClient()},
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "PipelineRun")
		os.Exit(1)
	}

	// Add health check endpoints
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting Pipeline operator")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
