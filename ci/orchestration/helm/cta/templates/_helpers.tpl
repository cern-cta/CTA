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
{{- default (printf "cta/%s@%s" (include "cta.fullname" .) (upper .values.kerberos.defaultRealm))
            .values.config.auth.kerberos.servicePrincipal -}}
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
