package v1

import (
	"strings"

	"github.com/google/uuid"
)

// ProjectSecretsName is the name of the single managed Secret that holds
// project-scoped user secrets (RFC 026 P1.5) — one per project namespace,
// keyed by the caller-supplied secret name under Data.
//
// It lives in this leaf CRD-types package (imported by both the operator
// controllers and pipeline-api) so neither side has to import the other just
// to name the Secret. pipeline-api's pkg/pipelineapi/k8s.ProjectSecretsName is
// an alias of this constant.
const ProjectSecretsName = "datuplet-project-secrets"

// ProjectNamespacePrefix precedes the Datuplet project UUID in the name of a
// project's namespace.
const ProjectNamespacePrefix = "datuplet-"

// ProjectIDFromNamespace returns the Datuplet project UUID a project namespace
// is named after; ok is false for any other namespace.
func ProjectIDFromNamespace(namespace string) (id uuid.UUID, ok bool) {
	s, found := strings.CutPrefix(namespace, ProjectNamespacePrefix)
	if !found {
		return uuid.Nil, false
	}
	id, err := uuid.Parse(s)
	if err != nil || id.String() != s {
		return uuid.Nil, false
	}
	return id, true
}
