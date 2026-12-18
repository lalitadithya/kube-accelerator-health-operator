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

{{/*
Labels of the quarantine objects.
*/}}
{{- define "kube-accelerator-health-operator.quarantine.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: quarantine
{{- end }}

{{/*
Selector labels of the quarantine objects.
*/}}
{{- define "kube-accelerator-health-operator.quarantine.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: quarantine
{{- end }}

{{/*
Labels of the drainer objects.
*/}}
{{- define "kube-accelerator-health-operator.drainer.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: drainer
{{- end }}

{{/*
Selector labels of the drainer objects.
*/}}
{{- define "kube-accelerator-health-operator.drainer.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: drainer
{{- end }}

{{/*
Labels of the remediation objects.
*/}}
{{- define "kube-accelerator-health-operator.remediation.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: remediation
{{- end }}

{{/*
Selector labels of the remediation objects.
*/}}
{{- define "kube-accelerator-health-operator.remediation.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: remediation
{{- end }}

{{/*
Labels of the revalidation objects.
*/}}
{{- define "kube-accelerator-health-operator.revalidation.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: revalidation
{{- end }}

{{/*
Selector labels of the revalidation objects.
*/}}
{{- define "kube-accelerator-health-operator.revalidation.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: revalidation
{{- end }}

{{/*
Labels of the lifecycle objects.
*/}}
{{- define "kube-accelerator-health-operator.lifecycle.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: lifecycle
{{- end }}

{{/*
Selector labels of the lifecycle objects.
*/}}
{{- define "kube-accelerator-health-operator.lifecycle.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: lifecycle
{{- end }}

{{/*
Labels of the pod device mapper objects.
*/}}
{{- define "kube-accelerator-health-operator.podDeviceMapper.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: pod-device-mapper
{{- end }}

{{/*
Selector labels of the pod device mapper objects.
*/}}
{{- define "kube-accelerator-health-operator.podDeviceMapper.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: pod-device-mapper
{{- end }}

{{/*
Labels of the apiserver objects.
*/}}
{{- define "kube-accelerator-health-operator.apiserver.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: apiserver
{{- end }}

{{/*
Selector labels of the apiserver objects.
*/}}
{{- define "kube-accelerator-health-operator.apiserver.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: apiserver
{{- end }}

{{/*
The API groups of the Incidents in the rules of the router and of the stages:
the group of the CRD, and the group of the apiserver when it serves them.
*/}}
{{- define "kube-accelerator-health-operator.incidentGroups" -}}
- accelerator-health.node.x-k8s.io
{{- if .Values.apiserver.incidents.enabled }}
- apiserver.accelerator-health.node.x-k8s.io
{{- end }}
{{- end }}
