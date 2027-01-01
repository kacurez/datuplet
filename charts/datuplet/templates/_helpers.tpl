{{/* charts/datuplet/templates/_helpers.tpl */}}

{{/*
datuplet.image — render "<repository>:<tag>", defaulting the tag to the
chart appVersion (RFC 024 W2: charts are released as committed; the release
pipeline no longer rewrites values). Usage:
  {{ include "datuplet.image" (dict "img" .Values.image.pipelineApi "root" $) }}
*/}}
{{- define "datuplet.image" -}}
{{- printf "%s:%s" .img.repository (.img.tag | default .root.Chart.AppVersion) -}}
{{- end -}}

{{- define "datuplet.prefix" -}}
{{- /* Empty prefix — namespace disambiguates cross-install collisions. */ -}}
{{- end -}}

{{- define "datuplet.labels" -}}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: datuplet
{{- end -}}

{{- define "datuplet.selectorLabels" -}}
app.kubernetes.io/name: {{ .name }}
app.kubernetes.io/instance: {{ .ctx.Release.Name }}
app.kubernetes.io/part-of: datuplet
{{- end -}}

{{/* RS256 signing key (keys signing-key.pem, signing-key.pub). The keygen hook
     generates it unless the user names their own. */}}
{{- define "datuplet.signingKeySecret" -}}
{{- .Values.pipelineApi.signingKey.existingSecret | default "signing-key" -}}
{{- end -}}

{{/* OpenFGA preshared API key (key `keys`). A global because the Lakekeeper
     subchart's extraEnv reads it too. */}}
{{- define "datuplet.openfgaApiKeySecret" -}}
{{- .Values.global.datuplet.openfga.apiKeySecret -}}
{{- end -}}

{{/* DATABASE_URL env entry for every process that uses pipeline-api's
     database. TLS is the user's choice, in the URL. */}}
{{- define "datuplet.databaseUrlEnv" -}}
- name: DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.postgres.pipelineApi.existingSecret | quote }}
      key: uri
{{- end -}}

{{/* Shared app-worker Secret (RFC 028 Part 7). Two keys: `service-token` (the
     internal-API credential mounted into BOTH app-worker and pipeline-api —
     same value, one Secret) and `cookie-hmac-key` (app-worker only). Generated
     by the keygen hook. */}}
{{- define "datuplet.appWorkerSecret" -}}
datuplet-app-worker
{{- end -}}

{{- define "datuplet.openfgaHttpUrl" -}}
http://openfga.{{ .Release.Namespace }}.svc.cluster.local:8080
{{- end -}}

{{/* In-cluster lakekeeper catalog URL (with /catalog suffix pipeline-api expects). */}}
{{- define "datuplet.lakekeeperUrl" -}}
{{- if .Values.warehouse.lakekeeperUrl -}}
{{- .Values.warehouse.lakekeeperUrl -}}
{{- else -}}
http://lakekeeper.{{ .Release.Namespace }}.svc.cluster.local:8181/catalog
{{- end -}}
{{- end -}}

{{/* pipeline-api's own public URL used for OIDC discovery doc + JWKS issuer.
     Defaults to in-cluster Service URL when publicUrl is not set. */}}
{{- define "datuplet.pipelineApiPublicUrl" -}}
{{- if .Values.pipelineApi.publicUrl -}}
{{- .Values.pipelineApi.publicUrl -}}
{{- else -}}
http://{{ include "datuplet.prefix" . }}pipeline-api.{{ .Release.Namespace }}.svc.cluster.local:8081
{{- end -}}
{{- end -}}

{{/* pipeline-api's in-cluster Service URL — used by sibling components
     (operator, DG sidecars, commit Jobs) that need to reach pipeline-api
     from inside the cluster regardless of any external publicUrl override.
     ALWAYS the in-cluster Service DNS — never honours publicUrl, because
     publicUrl is for external (browser / CLI) consumers and may not
     resolve from in-cluster pods. */}}
{{- define "datuplet.pipelineApiInClusterUrl" -}}
http://{{ include "datuplet.prefix" . }}pipeline-api.{{ .Release.Namespace }}.svc.cluster.local:8081
{{- end -}}
