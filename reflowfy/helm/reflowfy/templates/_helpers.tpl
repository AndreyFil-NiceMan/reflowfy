{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "reflowfy.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "reflowfy.labels" -}}
helm.sh/chart: {{ include "reflowfy.chart" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: reflowfy
{{- end }}

{{/*
PostgreSQL host - returns internal service name if deployed, external host otherwise
*/}}
{{- define "reflowfy.postgresql.host" -}}
{{- if .Values.postgresql.enabled }}
{{- printf "%s-postgresql" .Release.Name }}
{{- else }}
{{- .Values.postgresql.external.host }}
{{- end }}
{{- end }}

{{/*
PostgreSQL port
*/}}
{{- define "reflowfy.postgresql.port" -}}
{{- if .Values.postgresql.enabled }}
{{- 5432 }}
{{- else }}
{{- .Values.postgresql.external.port | default 5432 }}
{{- end }}
{{- end }}

{{/*
PostgreSQL database
*/}}
{{- define "reflowfy.postgresql.database" -}}
{{- if .Values.postgresql.enabled }}
{{- .Values.postgresql.auth.database }}
{{- else }}
{{- .Values.postgresql.external.database | default "reflowfy" }}
{{- end }}
{{- end }}

{{/*
PostgreSQL username
*/}}
{{- define "reflowfy.postgresql.username" -}}
{{- if .Values.postgresql.enabled }}
{{- .Values.postgresql.auth.username }}
{{- else }}
{{- .Values.postgresql.external.username | default "reflowfy" }}
{{- end }}
{{- end }}

{{/*
PostgreSQL password secret name
*/}}
{{- define "reflowfy.postgresql.secretName" -}}
{{- if .Values.postgresql.enabled }}
{{- tpl (.Values.postgresql.auth.existingSecret | default (printf "%s-postgresql" .Release.Name)) . }}
{{- else if .Values.postgresql.external.existingSecret }}
{{- .Values.postgresql.external.existingSecret }}
{{- else }}
{{- printf "%s-postgresql-external" .Release.Name }}
{{- end }}
{{- end }}

{{/*
PostgreSQL password secret key
*/}}
{{- define "reflowfy.postgresql.secretKey" -}}
{{- if and .Values.postgresql.enabled .Values.postgresql.auth.existingSecret -}}
{{- tpl ((.Values.postgresql.auth.secretKeys | default dict).userPasswordKey | default "password") . -}}
{{- else if .Values.postgresql.enabled -}}
password
{{- else if .Values.postgresql.external.existingSecret -}}
{{- .Values.postgresql.external.existingSecretPasswordKey | default "password" -}}
{{- else -}}
password
{{- end -}}
{{- end }}

{{/*
Database URL (with password placeholder for envsubst or direct injection)
*/}}
{{- define "reflowfy.databaseUrl" -}}
postgresql://{{ include "reflowfy.postgresql.username" . }}:$(DATABASE_PASSWORD)@{{ include "reflowfy.postgresql.host" . }}:{{ include "reflowfy.postgresql.port" . }}/{{ include "reflowfy.postgresql.database" . }}
{{- if and (not .Values.postgresql.enabled) .Values.postgresql.external.options }}?{{ .Values.postgresql.external.options }}{{ end }}
{{- end }}

{{/*
What the manager and the workers reach the database with.
*/}}
{{- define "reflowfy.database.env" -}}
- name: DATABASE_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "reflowfy.postgresql.secretName" . }}
      key: {{ include "reflowfy.postgresql.secretKey" . }}
- name: DATABASE_URL
  value: {{ include "reflowfy.databaseUrl" . | quote }}
{{- end }}

{{/*
A service's connections to the database (`<service>.dbPool`). One left blank is left out: the
service's own default.
*/}}
{{- define "reflowfy.dbPool.env" -}}
{{- if not (or (kindIs "invalid" .size) (eq (toString .size) "")) }}
- name: DB_POOL_SIZE
  value: {{ .size | quote }}
{{- end }}
{{- if not (or (kindIs "invalid" .maxOverflow) (eq (toString .maxOverflow) "")) }}
- name: DB_MAX_OVERFLOW
  value: {{ .maxOverflow | quote }}
{{- end }}
{{- end }}

{{/*
The Secret (key token) that the chart makes for the rate scheduler, unless
reflowManager.rateSchedulerSecret names one of yours.
*/}}
{{- define "reflowfy.rateScheduler.ownSecret" -}}
{{- printf "%s-rate-scheduler" .Release.Name }}
{{- end }}
{{- define "reflowfy.rateScheduler.tokenEnv" -}}
- name: REFLOWFY_RATE_SCHEDULER_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ .Values.reflowManager.rateSchedulerSecret | default (include "reflowfy.rateScheduler.ownSecret" .) | quote }}
      key: token
{{- end }}

{{/*
Kafka bootstrap servers
*/}}
{{- define "reflowfy.kafka.bootstrapServers" -}}
{{- .Values.kafka.external.bootstrapServers }}
{{- end }}

{{/*
Kafka topic
*/}}
{{- define "reflowfy.kafka.topic" -}}
{{- .Values.kafka.topic | default "reflow.jobs" }}
{{- end }}

{{/*
Kafka group ID
*/}}
{{- define "reflowfy.kafka.groupId" -}}
{{- .Values.kafka.groupId | default "reflowfy-workers" }}
{{- end }}

{{/*
Kafka SASL secret name - external secret if provided, otherwise chart-generated
*/}}
{{- define "reflowfy.kafka.secretName" -}}
{{- if .Values.kafka.sasl.existingSecret }}
{{- .Values.kafka.sasl.existingSecret }}
{{- else }}
{{- printf "%s-kafka-sasl" .Release.Name }}
{{- end }}
{{- end }}

{{/*
Kafka SASL secret username key
*/}}
{{- define "reflowfy.kafka.usernameKey" -}}
{{- .Values.kafka.sasl.existingSecretUsernameKey | default "username" }}
{{- end }}

{{/*
Kafka SASL secret password key
*/}}
{{- define "reflowfy.kafka.passwordKey" -}}
{{- .Values.kafka.sasl.existingSecretPasswordKey | default "password" }}
{{- end }}

{{/*
Map the app SASL mechanism to the value KEDA's Kafka scaler expects
*/}}
{{- define "reflowfy.kafka.kedaSaslMechanism" -}}
{{- $m := .Values.kafka.sasl.mechanism | upper -}}
{{- if eq $m "SCRAM-SHA-256" -}}scram_sha256
{{- else if eq $m "SCRAM-SHA-512" -}}scram_sha512
{{- else -}}plaintext
{{- end -}}
{{- end }}

{{/*
KEDA TLS flag derived from the SASL security protocol
*/}}
{{- define "reflowfy.kafka.kedaTls" -}}
{{- if contains "SSL" (.Values.kafka.sasl.securityProtocol | upper) -}}enable
{{- else -}}disable
{{- end -}}
{{- end }}

{{/*
Whether Kafka is TLS without SASL: securityProtocol SSL while sasl.enabled is false. The other
protocols of the setting need SASL, and its default is one of them.
*/}}
{{- define "reflowfy.kafka.tlsOnly" -}}
{{- if and (not .Values.kafka.sasl.enabled) (eq (toString .Values.kafka.sasl.securityProtocol | upper) "SSL") }}true{{ end }}
{{- end }}

{{/*
Kafka's security variables, part of `reflowfy.kafka.env`. With SASL,
username and password are read from the Kafka SASL secret; protocol and mechanism are plain
config values.
*/}}
{{- define "reflowfy.kafka.securityEnv" -}}
{{- if include "reflowfy.kafka.tlsOnly" . -}}
- name: KAFKA_SECURITY_PROTOCOL
  value: "SSL"
{{- else if .Values.kafka.sasl.enabled -}}
- name: KAFKA_SECURITY_PROTOCOL
  value: {{ .Values.kafka.sasl.securityProtocol | quote }}
- name: KAFKA_SASL_MECHANISM
  value: {{ .Values.kafka.sasl.mechanism | quote }}
- name: KAFKA_SASL_USERNAME
  valueFrom:
    secretKeyRef:
      name: {{ include "reflowfy.kafka.secretName" . }}
      key: {{ include "reflowfy.kafka.usernameKey" . }}
- name: KAFKA_SASL_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "reflowfy.kafka.secretName" . }}
      key: {{ include "reflowfy.kafka.passwordKey" . }}
{{- end }}
{{- end }}

{{/*
Every Kafka variable of the services that connect to it: the worker reads the topic in the group,
the manager's health report asks how far that same group is behind.
*/}}
{{- define "reflowfy.kafka.env" -}}
- name: KAFKA_BOOTSTRAP_SERVERS
  value: {{ include "reflowfy.kafka.bootstrapServers" . | quote }}
- name: KAFKA_TOPIC
  value: {{ include "reflowfy.kafka.topic" . | quote }}
- name: KAFKA_GROUP_ID
  value: {{ include "reflowfy.kafka.groupId" . | quote }}
{{- with include "reflowfy.kafka.securityEnv" . }}
{{ . }}
{{- end }}
{{- end }}

{{/*
Observability env: environment tag, log destination/shipping (Elastic), and traces.
Emitted into every service so production ships to Elastic and is filterable by
service.environment in Kibana. The ES password comes from a Secret, never inline.
*/}}
{{- define "reflowfy.observability.env" -}}
{{- /* Pod identity (downward API): every log line carries kubernetes.pod.name, so with
       several replicas you can tell which pod wrote it. */ -}}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: NODE_NAME
  valueFrom:
    fieldRef:
      fieldPath: spec.nodeName
- name: ENVIRONMENT
  value: {{ .Values.observability.environment | default "production" | quote }}
- name: LOG_DESTINATION
  value: {{ .Values.observability.logDestination | default "stdout" | quote }}
- name: LOG_JSON
  value: {{ .Values.observability.logJson | quote }}
{{- with .Values.observability.elasticLog }}
{{- if .url }}
- name: ELASTIC_LOG_URL
  value: {{ .url | quote }}
- name: ELASTIC_LOG_INDEX
  value: {{ .index | default "reflowfy-logs" | quote }}
- name: ELASTIC_LOG_VERIFY_CERTS
  value: {{ .verifyCerts | default false | quote }}
{{- if not (or (kindIs "invalid" .flushDocs) (eq (toString .flushDocs) "")) }}
- name: ELASTIC_LOG_FLUSH_DOCS
  value: {{ include "reflowfy.number" .flushDocs | quote }}
{{- end }}
{{- if not (or (kindIs "invalid" .flushSeconds) (eq (toString .flushSeconds) "")) }}
- name: ELASTIC_LOG_FLUSH_SECONDS
  value: {{ .flushSeconds | quote }}
{{- end }}
{{- if not (or (kindIs "invalid" .queueMax) (eq (toString .queueMax) "")) }}
- name: ELASTIC_LOG_QUEUE_MAX
  value: {{ include "reflowfy.number" .queueMax | quote }}
{{- end }}
{{- if .caCerts }}
- name: ELASTIC_LOG_CA_CERTS
  value: {{ .caCerts | quote }}
{{- end }}
{{- if .username }}
- name: ELASTIC_LOG_USERNAME
  value: {{ include "reflowfy.text" .username | quote }}
{{- end }}
{{- if or .password .existingSecret }}
- name: ELASTIC_LOG_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ .existingSecret | default (printf "%s-elastic-log" $.Release.Name) }}
      key: {{ .existingSecretPasswordKey | default "password" }}
{{- end }}
{{- end }}
{{- end }}
{{- if and .Values.telemetry.enabled .Values.observability.otel.endpoint }}
{{- fail "telemetry.enabled runs a collector of its own: leave observability.otel.endpoint blank" }}
{{- end }}
{{- with .Values.observability.otel }}
{{- if or .endpoint $.Values.telemetry.enabled }}
{{- if $.Values.telemetry.enabled }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: "http://{{ $.Release.Name }}-otel-collector:4318"
- name: OTLP_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "reflowfy.telemetry.secret" $ }}
      key: token
- name: OTEL_EXPORTER_OTLP_HEADERS
  value: "authorization=Bearer%20$(OTLP_TOKEN)"
{{- else }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ .endpoint | quote }}
{{- end }}
- name: OTEL_TRACES_SAMPLER
  value: "traceidratio"
- name: OTEL_TRACES_SAMPLER_ARG
  value: {{ .tracesSamplerArg | quote }}
{{- with .jobs }}
{{- if not (or (kindIs "invalid" .sampleRatio) (eq (toString .sampleRatio) "")) }}
- name: REFLOWFY_TRACE_SAMPLE_RATIO
  value: {{ .sampleRatio | quote }}
{{- end }}
- name: REFLOWFY_TRACE_KEEP_ERRORS
  value: {{ .keepErrors | quote }}
{{- if .slowJobSeconds }}
- name: REFLOWFY_TRACE_SLOW_JOB_SECONDS
  value: {{ .slowJobSeconds | quote }}
{{- end }}
- name: REFLOWFY_TRACE_STEPS
  value: {{ .steps | quote }}
- name: REFLOWFY_TRACE_MAX_BUFFERED_SPANS
  value: {{ include "reflowfy.number" .maxBufferedSpans | quote }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
REFLOWFY_API_TOKEN for the api and reflow-manager containers (only when a token or an
existing Secret is configured: unset, both services run without authentication).
*/}}
{{- define "reflowfy.auth.env" -}}
{{- with .Values.auth }}
{{- if or .apiToken .existingSecret }}
- name: REFLOWFY_API_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ .existingSecret | default (printf "%s-api-token" $.Release.Name) }}
      key: {{ .existingSecretKey | default "token" }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
The manager's history sync to ClickHouse and its /analytics/* reads (analytics.enabled).
The writer's password comes from clickhouse.existingSecret (key writer-password) or the
chart's <release>-clickhouse Secret; the reader's (clickhouse.users.reader, read-only,
for /analytics/*) from the same Secret, key reader-password.
*/}}
{{- define "reflowfy.analytics.env" -}}
{{- if .Values.analytics.enabled }}
{{- $ch := .Values.clickhouse }}
- name: ANALYTICS_ENABLED
  value: "true"
- name: CLICKHOUSE_URL
  value: {{ required "analytics.enabled needs clickhouse.endpoint (https://host:8443, ClickHouse's HTTP interface)" $ch.endpoint | quote }}
- name: CLICKHOUSE_USER
  value: {{ $ch.users.writer | quote }}
{{- if or $ch.existingSecret $ch.writerPassword }}
- name: CLICKHOUSE_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $ch.existingSecret | default (printf "%s-clickhouse" $.Release.Name) }}
      key: writer-password
{{- end }}
{{- if $ch.users.reader }}
- name: CLICKHOUSE_QUERY_USER
  value: {{ $ch.users.reader | quote }}
{{- if or $ch.existingSecret $ch.readerPassword }}
- name: CLICKHOUSE_QUERY_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $ch.existingSecret | default (printf "%s-clickhouse" $.Release.Name) }}
      key: reader-password
      optional: true
{{- end }}
{{- end }}
- name: CLICKHOUSE_DATABASE
  value: {{ $ch.database | quote }}
{{- if $ch.cluster }}
- name: CLICKHOUSE_CLUSTER
  value: {{ $ch.cluster | quote }}
{{- end }}
{{- if $ch.caSecret }}
- name: CLICKHOUSE_CA_CERTS
  value: /etc/reflowfy/clickhouse-ca/ca.crt
{{- end }}
{{- with .Values.analytics }}
- name: ANALYTICS_RETENTION_DAYS
  value: {{ include "reflowfy.number" .retentionDays | quote }}
- name: ANALYTICS_SYNC_INTERVAL_SECONDS
  value: {{ include "reflowfy.number" .syncIntervalSeconds | quote }}
- name: ANALYTICS_SYNC_BATCH
  value: {{ include "reflowfy.number" .syncBatch | quote }}
- name: ANALYTICS_SYNC_OVERLAP_SECONDS
  value: {{ include "reflowfy.number" .syncOverlapSeconds | quote }}
- name: ANALYTICS_SYNC_LEASE_SECONDS
  value: {{ include "reflowfy.number" .syncLeaseSeconds | quote }}
- name: ANALYTICS_MAX_HOLD_HOURS
  value: {{ include "reflowfy.number" .maxHoldHours | quote }}
- name: ANALYTICS_TRACEBACK_MAX_CHARS
  value: {{ include "reflowfy.number" .tracebackMaxChars | quote }}
- name: ANALYTICS_MAX_RANGE_DAYS
  value: {{ include "reflowfy.number" .maxRangeDays | quote }}
- name: ANALYTICS_QUERY_TIMEOUT_SECONDS
  value: {{ include "reflowfy.number" .queryTimeoutSeconds | quote }}
- name: ANALYTICS_MAX_RESULT_ROWS
  value: {{ include "reflowfy.number" .maxResultRows | quote }}
{{- end }}
{{- with .Values.telemetry }}
- name: TELEMETRY_ENABLED
  value: {{ .enabled | quote }}
- name: TELEMETRY_DATABASE
  value: {{ .database | quote }}
- name: TELEMETRY_RETENTION_DAYS
  value: {{ include "reflowfy.number" .retentionDays | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
The Secret (key token) the services show the telemetry collector.
*/}}
{{- define "reflowfy.telemetry.secret" -}}
{{- .Values.telemetry.existingSecret | default (printf "%s-otel-collector" .Release.Name) -}}
{{- end -}}

{{/*
Behind an Ingress or an edge Route, TLS ends at the proxy and the pod sees plain http.
uvicorn believes X-Forwarded-Proto only from the addresses listed here (default: localhost),
so without this its redirects (a path with a trailing slash) send an https client to http://.
The proxy's pod IP is not known in advance, hence "*". A caller can then forge the client IP
in the access log; nothing decides access by it or by the scheme.
*/}}
{{- define "reflowfy.proxy.env" -}}
- name: FORWARDED_ALLOW_IPS
  value: "*"
{{- end -}}

{{/*
Keeps a stopping pod serving until the Ingress controller has stopped sending to it. SIGTERM
arrives before the controller's endpoint list changes, so without this every deploy answered
502 for a second or two.
*/}}
{{- define "reflowfy.drain.lifecycle" -}}
lifecycle:
  preStop:
    exec:
      command: ["sleep", "5"]
{{- end -}}

{{/*
A text that may be written as a number, such as the image tag 20261223: a values file's numbers are
floats, written 2.0261223e+07 as they are.
*/}}
{{- define "reflowfy.text" -}}
{{- if and (kindIs "float64" .) (eq . (floor .)) }}{{ printf "%.0f" . }}{{ else }}{{ toString . }}{{ end -}}
{{- end -}}

{{/*
A whole number as a variable takes it: 2000000 from a values file is a float, written 2e+06 as it
is. One left blank stays blank, which history's settings read as their default, not as 0.
*/}}
{{- define "reflowfy.number" -}}
{{- if not (or (kindIs "invalid" .) (eq (toString .) "")) }}{{ int64 . }}{{ end -}}
{{- end -}}

{{/*
A container's variables: the chart's own (`chart`, a YAML list), then `extraEnv` and
`<service>.extraEnv`.
A name of the chart's own is replaced where it stands, since DATABASE_URL reads the
DATABASE_PASSWORD before it, and a name twice in one container makes an upgrade lose one of them.
*/}}
{{- define "reflowfy.env" -}}
{{- $given := dict -}}
{{- $names := list -}}
{{- range concat (.root.Values.extraEnv | default list) (.service.extraEnv | default list) -}}
{{- $_ := set $given .name . -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- $env := list -}}
{{- $done := list -}}
{{- range fromYamlArray .chart -}}
{{- if kindIs "string" . -}}
{{- fail (printf "a setting makes the variables of a service unreadable: %s" .) -}}
{{- end -}}
{{- $env = append $env (get $given .name | default .) -}}
{{- $done = append $done .name -}}
{{- end -}}
{{- range uniq $names -}}
{{- if not (has . $done) -}}
{{- $env = append $env (get $given .) -}}
{{- end -}}
{{- end -}}
{{- toYaml $env -}}
{{- end -}}

{{/*
Whole Secrets and ConfigMaps as variables (`extraEnvFrom`, `<service>.extraEnvFrom`). A name in
`reflowfy.env` wins over the same name here.
*/}}
{{- define "reflowfy.envFrom" -}}
{{- with concat (.root.Values.extraEnvFrom | default list) (.service.extraEnvFrom | default list) }}
envFrom:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/*
What the pods of every service carry: `root`, `service` (its values) and `name`. The Service and
the Deployment find the pods by the first labels, so `podLabels` cannot change those.
*/}}
{{- define "reflowfy.podMetadata" -}}
{{- if or .root.Values.deployTimestamp .service.podAnnotations }}
annotations:
  {{- if .root.Values.deployTimestamp }}
  reflowfy.io/restartedAt: {{ .root.Values.deployTimestamp | quote }}
  {{- end }}
  {{- with .service.podAnnotations }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
{{- end }}
labels:
  app: reflowfy-{{ .name }}
  app.kubernetes.io/instance: {{ .root.Release.Name }}
  app.kubernetes.io/component: {{ .name }}
  {{- with omit (.service.podLabels | default dict) "app" "app.kubernetes.io/instance" "app.kubernetes.io/component" }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
{{- end -}}

{{/*
The settings every service's pod and container take from the top of values.yaml.
*/}}
{{- define "reflowfy.podCommon" -}}
{{- with .Values.hostAliases }}
hostAliases:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.podSecurityContext }}
securityContext:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.global.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
{{- define "reflowfy.containerSecurity" -}}
{{- with .Values.securityContext }}
securityContext:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/*
The init container that waits for what a service needs: `root` and `for`, a list of manager,
database and kafka in the order to wait.
*/}}
{{- define "reflowfy.waitFor" -}}
{{- $scripts := list -}}
{{- range .for -}}
{{- $scripts = append $scripts (include (printf "reflowfy.waitFor.%s.script" .) $.root) -}}
{{- end -}}
initContainers:
  - name: wait-for-dependencies
    image: {{ .root.Values.busybox.image }}
    command:
      - sh
      - -c
      - |
        {{- join "\n\n" $scripts | nindent 8 }}
    env:
      {{- range .for }}
      {{- include (printf "reflowfy.waitFor.%s.env" .) $.root | nindent 6 }}
      {{- end }}
{{- end -}}
{{- define "reflowfy.waitFor.manager.script" -}}
echo "Waiting for ReflowManager at $REFLOW_MANAGER_HOST:$REFLOW_MANAGER_PORT..."
until nc -w 1 $REFLOW_MANAGER_HOST $REFLOW_MANAGER_PORT </dev/null; do
  echo "ReflowManager not ready, sleeping 2s..."
  sleep 2
done
echo "ReflowManager is ready!"
{{- end -}}
{{- define "reflowfy.waitFor.manager.env" -}}
- name: REFLOW_MANAGER_HOST
  value: "{{ .Release.Name }}-reflow-manager"
- name: REFLOW_MANAGER_PORT
  value: "{{ .Values.reflowManager.service.port }}"
{{- end -}}
{{- define "reflowfy.waitFor.database.script" -}}
echo "Waiting for PostgreSQL at $DATABASE_HOST:$DATABASE_PORT..."
until nc -w 1 $DATABASE_HOST $DATABASE_PORT </dev/null; do
  echo "PostgreSQL not ready, sleeping 2s..."
  sleep 2
done
echo "PostgreSQL is ready!"
{{- end -}}
{{- define "reflowfy.waitFor.database.env" -}}
- name: DATABASE_HOST
  value: {{ include "reflowfy.postgresql.host" . | quote }}
- name: DATABASE_PORT
  value: {{ include "reflowfy.postgresql.port" . | quote }}
{{- end -}}
{{- define "reflowfy.waitFor.kafka.script" -}}
echo "Waiting for Kafka at $KAFKA_BOOTSTRAP_SERVERS..."
# Extract host and port from the first broker in the list
first_broker=$(echo $KAFKA_BOOTSTRAP_SERVERS | cut -d, -f1)
host=$(echo $first_broker | cut -d: -f1)
port=$(echo $first_broker | cut -d: -f2)
until nc -w 1 $host $port </dev/null; do
  echo "Kafka not ready ($host:$port), sleeping 2s..."
  sleep 2
done
echo "Kafka is ready!"
{{- end -}}
{{- define "reflowfy.waitFor.kafka.env" -}}
- name: KAFKA_BOOTSTRAP_SERVERS
  value: {{ include "reflowfy.kafka.bootstrapServers" . | quote }}
{{- end -}}

{{/*
Where a service's pods run, as whom, and the volumes they get. Reflowfy's services never call the
cluster's API, so they get no token for it unless asked.
*/}}
{{- define "reflowfy.placement" -}}
{{- with .serviceAccountName }}
serviceAccountName: {{ . | quote }}
{{- end }}
automountServiceAccountToken: {{ .automountServiceAccountToken | default false }}
{{- with .nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .affinity }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .extraVolumes }}
volumes:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
