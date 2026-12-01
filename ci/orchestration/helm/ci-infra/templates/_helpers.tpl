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
