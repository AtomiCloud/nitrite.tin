{{/*
Expand the name of the chart.
*/}}
{{- define "golang-chart.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
allows triming of names
*/}}
{{- define "golang-chart.fullname-with-suffix" -}}
{{ $fname := (include "golang-chart.fullname" .root) }}
{{- printf "%s-%s" $fname .arg | trunc 63 | trimSuffix "-" }}
{{- end -}}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "golang-chart.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "golang-chart.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "golang-chart.labels" -}}
{{ include "golang-chart.selectorLabels" . }}
{{- range $k, $v := .Values.serviceTree }}
"atomi.cloud/{{ $k }}": "{{ $v }}"
{{- end }}
{{ include "golang-chart.durianLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Fleet where-from labels (observability §2). Alloy copies these to
durian.cloud.* signal attributes; the app never stamps them itself.
*/}}
{{- define "golang-chart.durianLabels" -}}
durian.cloud/landscape: {{ .Values.serviceTree.landscape | quote }}
durian.cloud/platform: {{ .Values.serviceTree.platform | quote }}
durian.cloud/service: {{ .Values.serviceTree.service | quote }}
durian.cloud/module: {{ .Values.serviceTree.module | default "" | quote }}
{{- end }}

{{/*
Pod identity envelope: downward API -> POD_*, OTEL_RESOURCE_ATTRIBUTES (the only
resource attributes the Go app passes on) and the readiness file. POD_NAME and
POD_UID are always defined here, before OTEL_RESOURCE_ATTRIBUTES expands them.
*/}}
{{- define "golang-chart.podEnv" -}}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: POD_UID
  valueFrom:
    fieldRef:
      fieldPath: metadata.uid
- name: OTEL_RESOURCE_ATTRIBUTES
  value: "k8s.pod.uid=$(POD_UID),k8s.pod.name=$(POD_NAME),k8s.container.name={{ .Chart.Name }}"
{{- end }}

{{/* Readiness file written by the app once the command is running */}}
{{- define "golang-chart.readyEnv" -}}
- name: NITRITE_READY_FILE
  value: {{ .Values.readyFile | quote }}
{{- end }}

{{/*
Common annotations
*/}}
{{- define "golang-chart.annotations" -}}
helm.sh/chart: {{ include "golang-chart.chart" . }}
atomi.cloud/chart: {{ include "golang-chart.chart" . }}
{{- range $k, $v := .Values.serviceTree }}
"atomi.cloud/{{ $k }}": "{{ $v }}"
{{- end }}
{{- range $k, $v := .Values.annotations }}
"{{ $k }}": "{{ $v }}"
{{- end }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "golang-chart.selectorLabels" -}}
app.kubernetes.io/name: {{ include "golang-chart.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- range $k, $v := .Values.atomiLabels }}
"atomi.cloud/{{ $k }}": "{{ $v }}"
{{- end }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "golang-chart.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "golang-chart.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* Optional secretKeyRef env for the shared Logto M2M variables */}}
{{- define "golang-chart.logtoEnv" -}}
{{- $secret := default .Values.envFromSecret .Values.logtoAuth.secretName -}}
{{- $explicit := dict -}}
{{- range .Values.env }}
{{- $_ := set $explicit .name true -}}
{{- end }}
{{- if and .Values.logtoAuth.enabled $secret }}
{{- range $name, $key := .Values.logtoAuth.keys }}
{{- if not (hasKey $explicit (printf "NITRITE_AUTH__%s" $name)) }}
- name: NITRITE_AUTH__{{ $name }}
  valueFrom:
    secretKeyRef:
      name: {{ $secret | quote }}
      key: {{ $key | quote }}
      optional: true
{{- end }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Annotations merged with a resource-specific map (serviceAccount / jobRbac).
Keys are de-duplicated (a later source wins), so a value repeated in both
.Values.annotations and the extra map can never render a duplicate YAML key,
which kubeconform -strict and strict YAML parsers reject.
Usage: include "golang-chart.annotationsWith" (list . .Values.serviceAccount.annotations)
*/}}
{{- define "golang-chart.annotationsWith" -}}
{{- $ctx := index . 0 -}}
{{- $extra := index . 1 | default dict -}}
{{- $m := dict "helm.sh/chart" (include "golang-chart.chart" $ctx) "atomi.cloud/chart" (include "golang-chart.chart" $ctx) -}}
{{- range $k, $v := $ctx.Values.serviceTree }}{{ $_ := set $m (printf "atomi.cloud/%s" $k) (toString $v) }}{{ end -}}
{{- range $k, $v := $ctx.Values.annotations }}{{ $_ := set $m $k (toString $v) }}{{ end -}}
{{- range $k, $v := $extra }}{{ $_ := set $m $k (toString $v) }}{{ end -}}
{{- toYaml $m -}}
{{- end }}
