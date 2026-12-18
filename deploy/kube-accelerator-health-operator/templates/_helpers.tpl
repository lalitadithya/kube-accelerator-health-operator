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
Labels of the TTL controller objects.
*/}}
{{- define "kube-accelerator-health-operator.ttl.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: ttl
{{- end }}

{{/*
Selector labels of the TTL controller objects.
*/}}
{{- define "kube-accelerator-health-operator.ttl.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: ttl
{{- end }}

{{/*
Labels of the node condition controller objects.
*/}}
{{- define "kube-accelerator-health-operator.nodeConditions.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: nodeconditions
{{- end }}

{{/*
Selector labels of the node condition controller objects.
*/}}
{{- define "kube-accelerator-health-operator.nodeConditions.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: nodeconditions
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
"true" when the apiserver runs more than one replica. The replicas then keep
the Incidents and the reports in MongoDB. Else "". The render fails for less
than one replica. It also fails for more than one replica without
apiserver.incidents.enabled or without MongoDB.
*/}}
{{- define "kube-accelerator-health-operator.apiserverHA" -}}
{{- $replicas := int .Values.apiserver.replicas }}
{{- if lt $replicas 1 }}
{{- fail "apiserver.replicas must be at least 1" }}
{{- end }}
{{- if gt $replicas 1 }}
{{- if not .Values.apiserver.incidents.enabled }}
{{- fail "apiserver.replicas above 1 needs apiserver.incidents.enabled: the replicas keep the Incidents and the IncidentReports in MongoDB" }}
{{- end }}
{{- if not .Values.apiserver.mongodb.uriSecret.name }}
{{- fail "apiserver.replicas above 1 needs apiserver.mongodb.uriSecret.name: the replicas keep the Incidents and the IncidentReports in MongoDB" }}
{{- end }}
{{- if .Values.apiserver.reports.persistence.enabled }}
{{- fail "apiserver.reports.persistence is for the SQLite file of one replica: with apiserver.replicas above 1, the IncidentReports are in MongoDB" }}
{{- end }}
{{- true }}
{{- end }}
{{- end }}

{{/*
"true" when the apiserver serves the Incidents from MongoDB, and the
controllers use them there: with apiserver.incidents.enabled. More than one
replica needs it. Else "".
*/}}
{{- define "kube-accelerator-health-operator.incidentsInAPIServer" -}}
{{- if .Values.apiserver.incidents.enabled }}
{{- true }}
{{- end }}
{{- end }}

{{/*
The API groups of the Incidents in the rules of the apiserver and of the
controllers: the group of the CRD, and the group of the apiserver when it
serves them.
*/}}
{{- define "kube-accelerator-health-operator.incidentGroups" -}}
- accelerator-health.node.x-k8s.io
{{- if include "kube-accelerator-health-operator.incidentsInAPIServer" . }}
- api.accelerator-health.node.x-k8s.io
{{- end }}
{{- end }}
