{{- /*
SPDX-FileCopyrightText: 2026 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Keep storage and Job identities stable when the library list is reordered. */}}
{{- define "virtual-tape-library.libraryName" -}}
{{- $name := printf "%s-%s" .root.Release.Name .library.name -}}
{{- if gt (len $name) 63 -}}
{{- fail (printf "release and library name must fit within 63 characters: %s" $name) -}}
{{- end -}}
{{- $name -}}
{{- end -}}

{{- define "virtual-tape-library.labels" -}}
app.kubernetes.io/name: {{ .root.Chart.Name | quote }}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .component | quote }}
app.kubernetes.io/part-of: "cta"
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | replace "+" "_" | quote }}
{{- end -}}

{{/* Cross-reference checks complement the structural checks in values.schema.json. */}}
{{- define "virtual-tape-library.validate" -}}
{{- $names := dict -}}
{{- $prefixes := dict -}}
{{- range .Values.libraries -}}
{{- if hasKey $names .name -}}
{{- fail (printf "duplicate library name: %s" .name) -}}
{{- end -}}
{{- $_ := set $names .name true -}}
{{- $libraryPrefixes := dict -}}
{{- range .tapes -}}
{{- if not (hasKey $.Values.mediaTypes .mediaType) -}}
{{- fail (printf "undefined media type: %s" .mediaType) -}}
{{- end -}}
{{- if hasKey $prefixes .vidPrefix -}}
{{- fail (printf "duplicate VID prefix: %s" .vidPrefix) -}}
{{- end -}}
{{- $prefix := .vidPrefix -}}
{{- range $other, $_ := $libraryPrefixes -}}
{{- if or (hasPrefix $other $prefix) (hasPrefix $prefix $other) -}}
{{- fail (printf "VID prefixes must not overlap: %s and %s" $prefix $other) -}}
{{- end -}}
{{- end -}}
{{- $_ := set $prefixes .vidPrefix true -}}
{{- $_ := set $libraryPrefixes .vidPrefix true -}}
{{- end -}}
{{- end -}}
{{- end -}}
