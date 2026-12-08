{{- /*
SPDX-FileCopyrightText: 2026 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Keep storage and Job identities stable when the library list is reordered. */}}
{{- define "ci-infra.virtualTapeLibrary.libraryName" -}}
{{- include "ci-infra.fullname" (dict "root" .root "name" (printf "virtual-tapes-%s" .library.name)) -}}
{{- end -}}

{{- define "ci-infra.virtualTapeLibrary.labels" -}}
app.kubernetes.io/name: {{ .root.Chart.Name | quote }}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .component | quote }}
app.kubernetes.io/part-of: "cta"
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | replace "+" "_" | quote }}
{{- end -}}

{{/* Cross-reference checks complement the structural checks in values.schema.json. */}}
{{- define "ci-infra.virtualTapeLibrary.validate" -}}
{{- $names := dict -}}
{{- $prefixes := dict -}}
{{- range .libraries -}}
{{- $mountMin := dig "mountDurationMinMs" 0 . | int64 -}}
{{- $mountMax := dig "mountDurationMaxMs" 0 . | int64 -}}
{{- if lt $mountMax $mountMin -}}
{{- fail (printf "library %s: mountDurationMaxMs must be >= mountDurationMinMs" .name) -}}
{{- end -}}
{{- if hasKey $names .name -}}
{{- fail (printf "duplicate library name: %s" .name) -}}
{{- end -}}
{{- $_ := set $names .name true -}}
{{- $libraryPrefixes := dict -}}
{{- range .tapes -}}
{{- if not (hasKey $.mediaTypes .mediaType) -}}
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
