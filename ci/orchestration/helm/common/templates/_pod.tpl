{{- /*
SPDX-FileCopyrightText: 2025-2026 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Extra PodSpec fields must not duplicate fields managed by the chart. */}}
{{- define "common.podExtraSpec" -}}
{{- $spec := . | default dict -}}
{{- range $key := list "containers" "initContainers" "volumes" "securityContext" "imagePullSecrets" "automountServiceAccountToken" "restartPolicy" -}}
{{- if hasKey $spec $key -}}
{{- fail (printf "pod.extraSpec.%s is managed by the chart; use the dedicated values instead" $key) -}}
{{- end -}}
{{- end -}}
{{- with $spec -}}
{{- toYaml . -}}
{{- end -}}
{{- end -}}

{{/* Preserve explicit component overrides, including false and empty lists. */}}
{{- define "common.securityContext" -}}
{{- mergeOverwrite (deepCopy (.shared | default dict)) (.local | default dict) | toYaml -}}
{{- end -}}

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
