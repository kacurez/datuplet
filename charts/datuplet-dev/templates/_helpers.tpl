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
{{- define "datuplet-dev.validateValues" -}}
{{- if or (kindIs "invalid" .Values.postgres.superuserPassword) (eq (toString .Values.postgres.superuserPassword) "") }}
{{- fail "postgres.superuserPassword must not be empty" }}
{{- end }}
{{- $seen := dict }}
{{- range $consumer, $db := .Values.postgres.databases }}
{{- if or (kindIs "invalid" $db.password) (eq (toString $db.password) "") }}
{{- fail (printf "postgres.databases.%s.password must not be empty" $consumer) }}
{{- end }}
{{- range $field := list "database" "user" }}
{{- $name := toString (index $db $field) }}
{{- if not (regexMatch "^[a-z_][a-z0-9_]{0,62}$" $name) }}
{{- fail (printf "postgres.databases.%s.%s: %q is not a valid name (a lowercase letter or _ first, then lowercase letters, digits and _, at most 63 characters)" $consumer $field $name) }}
{{- end }}
{{- if and (eq $field "user") (or (eq $name "postgres") (hasPrefix "pg_" $name)) }}
{{- fail (printf "postgres.databases.%s.user: %q is reserved; postgres and names starting with pg_ belong to Postgres" $consumer $name) }}
{{- end }}
{{- if and (eq $field "database") (has $name (list "postgres" "template0" "template1")) }}
{{- fail (printf "postgres.databases.%s.database: %q is reserved by Postgres" $consumer $name) }}
{{- end }}
{{- $key := printf "%s %s" $field $name }}
{{- if hasKey $seen $key }}
{{- fail (printf "postgres.databases.%s.%s and postgres.databases.%s.%s are both %q; each consumer needs its own" (get $seen $key) $field $consumer $field $name) }}
{{- end }}
{{- $_ := set $seen $key $consumer }}
{{- end }}
{{- end }}
{{- end -}}
