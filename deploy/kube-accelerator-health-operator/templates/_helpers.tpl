{{/*
The release name, followed by the chart name unless the release name contains
it. Truncated at 63 characters, the limit of a DNS label.
*/}}
{{- define "kube-accelerator-health-operator.fullname" -}}
{{- if contains .Chart.Name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/*
Labels of every object of the release.
*/}}
{{- define "kube-accelerator-health-operator.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels of every object of the release.
*/}}
{{- define "kube-accelerator-health-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
The name of the router objects.
*/}}
{{- define "kube-accelerator-health-operator.router.name" -}}
{{- include "kube-accelerator-health-operator.fullname" . | trunc 56 | trimSuffix "-" }}-router
{{- end }}

{{/*
Labels of the router objects.
*/}}
{{- define "kube-accelerator-health-operator.router.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: router
{{- end }}

{{/*
Selector labels of the router objects.
*/}}
{{- define "kube-accelerator-health-operator.router.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: router
{{- end }}
