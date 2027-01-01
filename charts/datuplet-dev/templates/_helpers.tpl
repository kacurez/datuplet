{{/* charts/datuplet-dev/templates/_helpers.tpl */}}

{{- define "datuplet-dev.labels" -}}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{ include "datuplet-dev.postgresSelectorLabels" . }}
{{- end -}}

{{/* values-for-datuplet.yaml selects name + part-of. */}}
{{- define "datuplet-dev.postgresSelectorLabels" -}}
app.kubernetes.io/name: datuplet-dev-postgres
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: datuplet
{{- end -}}
