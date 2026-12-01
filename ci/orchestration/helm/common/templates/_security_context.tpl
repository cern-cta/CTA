{{- /*
SPDX-FileCopyrightText: 2025 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Preserve explicit component overrides, including false and empty lists. */}}
{{- define "common.securityContext" -}}
{{- mergeOverwrite (deepCopy (.shared | default dict)) (.local | default dict) | toYaml -}}
{{- end -}}
