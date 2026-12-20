{{- define "local-path-csi.image" -}}
{{- required "image.repository is required" .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{/* Namespace of the objects of the chart: the one of the release unless another is named. */}}
{{- define "local-path-csi.namespace" -}}
{{- .Values.namespaceOverride | default .Release.Namespace }}
{{- end }}

{{- define "local-path-csi.labels" -}}
app.kubernetes.io/name: local-path-csi
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* Security context of a container that needs nothing from the node. */}}
{{- define "local-path-csi.restricted" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end }}

{{/* The configuration of the agent: checked here so that a typo fails the install, not the agent. */}}
{{- define "local-path-csi.config" -}}
{{- $pools := list }}
{{- range .Values.pools }}
{{- $entry := . }}
{{- $name := required "pools[].name is required" .name }}
{{- $backend := .backend | default "directory" }}
{{- $pool := dict "name" $name }}
{{- if eq $backend "directory" }}
{{- range $key := list "volumeGroup" "thinPool" "data" "metadata" }}
{{- if hasKey $entry $key }}{{ fail (printf "pools[%s].%s is of the thinLvm backend, and the pool is a directory" $name $key) }}{{ end }}
{{- end }}
{{- $_ := set $pool "path" (required "pools[].path is required" .path) }}
{{- if hasKey . "quota" }}{{ $_ := set $pool "quota" .quota }}{{ end }}
{{- if hasKey . "requireMountpoint" }}{{ $_ := set $pool "requireMountpoint" .requireMountpoint }}{{ end }}
{{- else if eq $backend "thinLvm" }}
{{- range $key := list "path" "quota" "requireMountpoint" }}
{{- if hasKey $entry $key }}{{ fail (printf "pools[%s].%s is of the directory backend, and the pool is a thin pool of LVM" $name $key) }}{{ end }}
{{- end }}
{{- $_ := set $pool "backend" $backend }}
{{- $_ := set $pool "volumeGroup" (required "pools[].volumeGroup is required with backend thinLvm" .volumeGroup) }}
{{- $_ := set $pool "thinPool" (required "pools[].thinPool is required with backend thinLvm" .thinPool) }}
{{- range $what := list "data" "metadata" }}
{{- if hasKey $entry $what }}
{{- $levels := dict }}
{{- range $level, $percent := get $entry $what }}
{{- if not (has $level (list "reclaimAt" "closeAt")) }}{{ fail (printf "pools[%s].%s.%s: reclaimAt or closeAt is expected" $name $what $level) }}{{ end }}
{{- $_ := set $levels $level ($percent | float64) }}
{{- end }}
{{- $_ := set $pool $what $levels }}
{{- end }}
{{- end }}
{{- else }}
{{- fail (printf "pools[%s].backend is %s: directory or thinLvm is expected" $name $backend) }}
{{- end }}
{{- if hasKey . "overcommit" }}{{ $_ := set $pool "overcommit" (.overcommit | float64) }}{{ end }}
{{- $pools = append $pools $pool }}
{{- end }}
{{- $transfer := dict "port" (.Values.transfer.port | int64) "concurrency" (.Values.transfer.concurrency | int64) "parallelism" (.Values.transfer.parallelism | int64) "bandwidthLimitKiB" (.Values.transfer.bandwidthLimitKiB | int64) "keepSource" (.Values.transfer.keepSource | toString) "compression" (.Values.transfer.compression | toString) "compressionLevel" (.Values.transfer.compressionLevel | int64) }}
{{- dict "pools" $pools "projectIdBase" (.Values.projectIdBase | int64) "transfer" $transfer | toJson }}
{{- end }}

{{/* Not empty when a pool is a thin pool of LVM: the agent then needs the devices of the node. */}}
{{- define "local-path-csi.thinLvm" -}}
{{- range .Values.pools }}{{ if eq (.backend | default "directory") "thinLvm" }}true{{ end }}{{ end }}
{{- end }}

{{/* Scrape annotations for a Prometheus that discovers pods by them. */}}
{{- define "local-path-csi.scrape" -}}
prometheus.io/scrape: "true"
prometheus.io/port: {{ .Values.metrics.port | quote }}
{{- end }}
