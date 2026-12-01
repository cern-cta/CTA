{{- /*
SPDX-FileCopyrightText: 2025 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{- define "cta.maintd.slugify" -}}
{{- regexReplaceAll "[^a-z0-9-]+" (lower .) "-" | trimAll "-" | trunc 63 -}}
{{- end -}}

{{- define "cta.maintd.toSnakeCase" -}}
{{- $s := . -}}
{{- $s = regexReplaceAll "([a-z0-9])([A-Z])" $s "${1}_${2}" -}}
{{- $s = regexReplaceAll "([A-Z]+)([A-Z][a-z])" $s "${1}_${2}" -}}
{{- lower $s -}}
{{- end -}}

{{/*
Keep integer TOML values out of scientific notation.
Adapted from https://github.com/helm/helm/issues/3001#issuecomment-2691953317
*/}}
{{- define "cta.maintd.stringOrNumber" -}}
{{- if kindIs "string" . }}
  {{- print . -}}
{{- else }}
  {{- int64 . | toString -}}
{{- end -}}
{{- end -}}
