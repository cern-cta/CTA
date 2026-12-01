{{- /*
SPDX-FileCopyrightText: 2025 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Component fields override shared defaults, including explicitly empty pull-secret lists. */}}
{{- define "common.images.image" -}}
{{- $image := mergeOverwrite (deepCopy (.shared | default dict)) .imageRoot -}}
{{- $repository := required "image.repository is required" $image.repository -}}
{{- $tag := required "image.tag is required" $image.tag -}}
{{- if $image.registry -}}
{{- printf "%s/%s:%s" $image.registry $repository ($tag | toString) | quote -}}
{{- else -}}
{{- printf "%s:%s" $repository ($tag | toString) | quote -}}
{{- end -}}
{{- end -}}

{{- define "common.images.pullPolicy" -}}
{{- $image := mergeOverwrite (deepCopy (.shared | default dict)) .imageRoot -}}
{{- $image.pullPolicy | default "IfNotPresent" | quote -}}
{{- end -}}

{{- define "common.images.pullSecrets" -}}
{{- $image := mergeOverwrite (deepCopy (.shared | default dict)) .imageRoot -}}
{{- $secrets := list -}}
{{- range $image.pullSecrets -}}
{{- $secrets = append $secrets (dict "name" .) -}}
{{- end -}}
{{- toYaml $secrets -}}
{{- end -}}
