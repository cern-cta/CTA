{{- /*
SPDX-FileCopyrightText: 2025 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Append component volumes and mounts after the shared entries. */}}
{{- define "common.extraVolumes" -}}
{{- with .shared.volumes }}
{{ toYaml . }}
{{- end }}
{{- with .local.volumes }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{- define "common.extraVolumeMounts" -}}
{{- with .shared.volumeMounts }}
{{ toYaml . }}
{{- end }}
{{- with .local.volumeMounts }}
{{ toYaml . }}
{{- end }}
{{- end }}
