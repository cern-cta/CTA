{{- /*
SPDX-FileCopyrightText: 2026 CERN
SPDX-License-Identifier: GPL-3.0-or-later
*/ -}}

{{/* Expand virtual groups into the explicit assignments used by the taped workload template. */}}
{{- define "cta.tapedDrives" -}}
{{- $taped := .Values.taped -}}
{{- if and $taped.drives $taped.virtualLibraries -}}
{{- fail "configure either taped.drives or taped.virtualLibraries, not both" -}}
{{- end -}}
{{- $drives := $taped.drives -}}
{{- $names := dict -}}
{{- range $library := $taped.virtualLibraries -}}
{{- $name := required "taped.virtualLibraries entries require a name" $library.name -}}
{{- if or (not (regexMatch "^[A-Za-z0-9]([-A-Za-z0-9_]*[A-Za-z0-9])?$" $name)) (hasKey $names $name) -}}
{{- fail (printf "invalid or duplicate virtual library name: %s" $name) -}}
{{- end -}}
{{- $_ := set $names $name true -}}
{{- $claim := required (printf "virtual library %s requires existingClaim" $name) $library.existingClaim -}}
{{- if not (regexMatch "^[0-9]+$" (toString $library.replicas)) -}}
{{- fail (printf "virtual library %s requires a nonnegative integer replicas" $name) -}}
{{- end -}}
{{- range $index := until (int $library.replicas) -}}
{{- $drives = append $drives (dict
    "name" (printf "virtual-%s-%d" $name $index)
    "logicalLibraryName" $name
    "device" "virtual:///var/lib/cta/virtual-library"
    "controlPath" "smc0"
    "existingClaim" $claim) -}}
{{- end -}}
{{- end -}}
{{- $drives | toYaml -}}
{{- end -}}
