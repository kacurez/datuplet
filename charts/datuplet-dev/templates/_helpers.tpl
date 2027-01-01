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

{{/* Database and role names end up in shell, SQL and URLs unescaped. Passwords
     are not restricted: they reach the script as env vars and the URL through
     urlquery. */}}
{{- define "datuplet-dev.validateNames" -}}
{{- range $consumer, $db := .Values.postgres.databases }}
{{- range $field := list "database" "user" }}
{{- $name := toString (index $db $field) }}
{{- if not (regexMatch "^[a-z_][a-z0-9_]{0,62}$" $name) }}
{{- fail (printf "postgres.databases.%s.%s: %q is not a valid name (a lowercase letter or _ first, then lowercase letters, digits and _, at most 63 characters)" $consumer $field $name) }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}
