{{- /*
SPDX-FileCopyrightText: 2025 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Reserve room for the component and resource suffix when truncating a release name. */}}
{{- define "cta.fullname" -}}
{{- $prefix := .root.Release.Name -}}
{{- $suffix := printf "-%s%s" (.values.nameOverride | default .component) (.suffix | default "") -}}
{{- if .values.fullnameOverride -}}
{{- $prefix = .values.fullnameOverride -}}
{{- $suffix = .suffix | default "" -}}
{{- end -}}
{{- $length := int (sub 63 (len $suffix)) -}}
{{- if lt $length 1 -}}
{{- fail "CTA component name and resource suffix must leave room for the release name" -}}
{{- end -}}
{{- printf "%s%s" ($prefix | trunc $length | trimSuffix "-") $suffix -}}
{{- end -}}

{{/* Workload selectors contain only release, component and workload identity. */}}
{{- define "cta.selectorLabels" -}}
app.kubernetes.io/name: {{ .root.Chart.Name | quote }}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .component | quote }}
{{- if hasKey . "index" }}
cta.cern.ch/taped-index: {{ .index | quote }}
{{- end }}
{{- if .routine }}
cta.cern.ch/routine: {{ .routine | quote }}
{{- end }}
{{- end -}}

{{- define "cta.labels" -}}
{{ include "cta.selectorLabels" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/part-of: "cta"
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | quote }}
{{- end -}}

{{- define "cta.adminApiPrincipal" -}}
{{- if .values.config.auth.kerberos.servicePrincipal -}}
{{- .values.config.auth.kerberos.servicePrincipal -}}
{{- else -}}
{{- $realm := required "adminApi.kerberos.defaultRealm or config.auth.kerberos.servicePrincipal is required for Kerberos" .values.kerberos.defaultRealm -}}
{{- printf "cta/%s@%s" (include "cta.fullname" .) $realm -}}
{{- end -}}
{{- end -}}

{{/* Only dual output needs a shell; exec keeps the service as the container's main process. */}}
{{- define "cta.serviceCommand" -}}
{{- $destination := .destination -}}
{{- if not (has $destination (list "stdout" "file" "both")) -}}
{{- fail "logging.destination must be one of: stdout, file, both" -}}
{{- end -}}
{{- $logFile := printf "/var/log/cta/%s.log" .service -}}
{{- /* Kubernetes reduces $$$$ to $$ before Bash expands the process ID. */}}
{{- if eq $destination "both" }}
command: ["/bin/bash", "-ec"]
args:
  - |
    tail --pid="$$$$" -n +1 -F {{ $logFile | quote }} &
    exec "$@"
  - {{ .service | quote }}
  - {{ printf "/usr/bin/%s" .service | quote }}
{{- else }}
command: [{{ printf "/usr/bin/%s" .service | quote }}]
args:
{{- end }}
  - --config-strict
  - {{ printf "--config=/etc/cta/%s.toml" .service | quote }}
  - --runtime-dir=/run/cta
{{- if ne $destination "stdout" }}
  - {{ printf "--log-file=%s" $logFile | quote }}
{{- end }}
{{- end -}}

{{/* Keep health handlers fixed while allowing per-service timing and enablement overrides. */}}
{{- define "cta.probes" -}}
{{- $context := . -}}
{{- $api := has .component (list "api-admin" "api-workflow") -}}
{{- range $kind := list "startup" "readiness" "liveness" -}}
{{- $probe := index $context.values.probes $kind -}}
{{- if $probe.enabled }}
{{ $kind }}Probe:
  {{- if $api }}
  {{- $config := $context.values.config }}
  exec:
    command:
      - /usr/local/bin/grpc-health-probe
      - -addr=localhost:{{ $config.grpc.port }}
      - -tls
      {{- if $config.tls.caCert }}
      - -tls-ca-cert={{ $config.tls.caCert }}
      {{- end }}
      - {{ printf "-tls-server-name=%s" (default (include "cta.fullname" $context) $context.values.probes.tlsServerName) | quote }}
      - -connect-timeout={{ $probe.timeoutSeconds }}s
      - -rpc-timeout={{ $probe.timeoutSeconds }}s
      {{- if and (eq $context.component "api-workflow") (eq $config.auth.method "mtls") }}
      - -tls-client-cert={{ $context.values.tls.probeClientCert.mountPath }}
      - -tls-client-key={{ $context.values.tls.probeClientKey.mountPath }}
      {{- end }}
  {{- else }}
  httpGet:
    path: {{ ternary "/health/live" "/health/ready" (eq $kind "liveness") }}
    port: {{ default $context.values.config.healthServer.port $context.healthPort }}
  {{- end }}
  initialDelaySeconds: {{ $probe.initialDelaySeconds }}
  periodSeconds: {{ $probe.periodSeconds }}
  timeoutSeconds: {{ $probe.timeoutSeconds }}
  successThreshold: {{ $probe.successThreshold }}
  failureThreshold: {{ $probe.failureThreshold }}
{{- end }}
{{- end -}}
{{- end -}}

{{/* Backend-specific fields are rejected by the other maintd build, even when disabled. */}}
{{- define "cta.maintd.routines" -}}
{{- if eq .Values.scheduler.backend "postgres" -}}
{{- omit .Values.maintd.routines "garbageCollect" "queueCleanup" | toYaml -}}
{{- else -}}
{{- omit .Values.maintd.routines "userActiveQueueCleanup" "repackActiveQueueCleanup"
    "userPendingQueueCleanup" "repackPendingQueueCleanup" "schedulerMaintenanceCleanup" | toYaml -}}
{{- end -}}
{{- end -}}

{{/* Isolate persistent log files for replicas sharing a claim. */}}
{{- define "cta.logEnv" -}}
{{- if . }}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
{{- end }}
{{- end -}}

{{/* Protect chart-managed rollout checksums from user annotation collisions. */}}
{{- define "cta.podAnnotations" -}}
{{- $annotations := .annotations | default dict -}}
{{- range $key := list "checksum/config" "checksum/otel" -}}
{{- if hasKey $annotations $key -}}
{{- fail (printf "%s.pod.annotations[%s] is reserved by the chart; use a separate annotation such as cta.cern.ch/credentials-revision" $.component $key) -}}
{{- end -}}
{{- end -}}
{{- with $annotations -}}
{{- toYaml . -}}
{{- end -}}
{{- end -}}

{{- define "cta.extraInitContainers" -}}
{{- with concat .root.Values.extraInitContainers .values.extraInitContainers }}
initContainers:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
