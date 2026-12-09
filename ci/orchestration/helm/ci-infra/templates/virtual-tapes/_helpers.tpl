{{- /*
SPDX-FileCopyrightText: 2026 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Normalize only Kubernetes names; keep the logical library name unchanged in configuration and paths. */}}
{{- define "ci-infra.virtualTapeLibrary.resourceName" -}}
{{- . | lower | replace "_" "-" -}}
{{- end -}}

{{/* Derive storage and Job identities from the logical library map key. */}}
{{- define "ci-infra.virtualTapeLibrary.libraryName" -}}
{{- include "ci-infra.fullname" (dict "root" .root "name" (printf "virtual-tapes-%s" (include "ci-infra.virtualTapeLibrary.resourceName" .libraryName))) -}}
{{- end -}}

{{- define "ci-infra.virtualTapeLibrary.labels" -}}
app.kubernetes.io/name: {{ .root.Chart.Name | quote }}
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .component | quote }}
app.kubernetes.io/part-of: "cta"
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | replace "+" "_" | quote }}
{{- end -}}

{{/* Validate the inventory used to provision virtual libraries. */}}
{{- define "ci-infra.virtualTapeLibrary.validate" -}}
{{- $prefixes := dict -}}
{{- $resourceNames := dict -}}
{{- range $libraryName, $library := .libraries -}}
{{- $resourceName := include "ci-infra.virtualTapeLibrary.resourceName" $libraryName -}}
{{/* Distinct logical names must not resolve to the same PVC and Job names. */}}
{{- if hasKey $resourceNames $resourceName -}}
{{- fail (printf "virtual libraries %s and %s normalize to the same Kubernetes name: %s"
    (get $resourceNames $resourceName) $libraryName $resourceName) -}}
{{- end -}}
{{- $_ := set $resourceNames $resourceName $libraryName -}}
{{- range $library.tapes -}}
{{/* Each inventory entry must reference a media type defined in virtualTapeLibrary.mediaTypes */}}
{{- if not (hasKey $.mediaTypes .mediaType) -}}
{{- fail (printf "undefined media type: %s" .mediaType) -}}
{{- end -}}
{{/* Prefixes must be unique across all libraries: each generates VIDs starting at <prefix>0001 */}}
{{- if hasKey $prefixes .vidPrefix -}}
{{- fail (printf "duplicate VID prefix: %s" .vidPrefix) -}}
{{- end -}}
{{- $_ := set $prefixes .vidPrefix true -}}
{{- end -}}
{{- end -}}
{{- end -}}
