{{- /*
SPDX-FileCopyrightText: 2025 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{- define "ci-infra.kerberos.fullname" -}}
  {{- printf "%s-%s" .Release.Name "kdc" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "ci-infra.kerberos.adminApiPrincipal" -}}
{{- default (printf "cta/%s@%s" .Values.credentialGeneration.adminApiHostname (upper .Values.kerberos.defaultRealm))
    .Values.kerberos.adminApiPrincipal -}}
{{- end -}}

{{/* Preserve the instance suffix when a long release name needs truncation. */}}
{{- define "ci-infra.fullname" -}}
{{- $suffix := printf "-%s" .name -}}
{{- $length := int (sub 63 (len $suffix)) -}}
{{- if lt $length 1 -}}
{{- fail "Infrastructure resource suffix must leave room for the release name" -}}
{{- end -}}
{{- printf "%s%s" (.root.Release.Name | trunc $length | trimSuffix "-") $suffix -}}
{{- end -}}
