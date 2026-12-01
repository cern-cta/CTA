{{- /*
SPDX-FileCopyrightText: 2025 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Descriptive labels shared by CTA services and tools; selectors are defined by each workload. */}}
{{- define "common.labels" -}}
{{- $values := .values | default dict -}}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/component: {{ $values.component | default .component | quote }}
app.kubernetes.io/part-of: {{ $values.partOf | default "cta" | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | quote }}
{{- end }}
