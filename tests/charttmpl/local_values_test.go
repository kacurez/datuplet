package charttmpl

import (
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// make deploy-local and the kind quickstart build app-worker locally, so the
// local values must not leave the chart on the GHCR image.
func TestLocalValuesUseTheLocalAppWorker(t *testing.T) {
	local := filepath.Join(chartsDir(t), "..", "tests", "local", "values-local-datuplet.yaml")
	c := pods(t, render(t, "datuplet", "-f", local))["Deployment/app-worker"].container(t, "app-worker")
	if c.Image != "datuplet/app-worker:latest" || c.ImagePullPolicy != corev1.PullIfNotPresent {
		t.Errorf("app-worker image %q, pull policy %q", c.Image, c.ImagePullPolicy)
	}
}
