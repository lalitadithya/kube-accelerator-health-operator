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
Labels of the controller-manager objects.
*/}}
{{- define "kube-accelerator-health-operator.controllerManager.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: controller-manager
{{- end }}

{{/*
Selector labels of the controller-manager objects.
*/}}
{{- define "kube-accelerator-health-operator.controllerManager.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: controller-manager
{{- end }}

{{/*
The names of the controllers of the controller-manager. The ServiceAccount of a controller is <name>-controller.
*/}}
{{- define "kube-accelerator-health-operator.controllers" -}}
quarantine drainer logcollector remediation validation newnode newnodegate preflight incident
{{- end }}

{{/*
The update mode of the VerticalPodAutoscaler: InPlaceOrRecreate, or Recreate when the CRD of the cluster lacks it.
*/}}
{{- define "kube-accelerator-health-operator.vpaUpdateMode" -}}
{{- $mode := "InPlaceOrRecreate" -}}
{{- $crd := lookup "apiextensions.k8s.io/v1" "CustomResourceDefinition" "" "verticalpodautoscalers.autoscaling.k8s.io" -}}
{{- range (dig "spec" "versions" list $crd) -}}
{{- $modes := dig "schema" "openAPIV3Schema" "properties" "spec" "properties" "updatePolicy" "properties" "updateMode" "enum" list . -}}
{{- if and (eq .name "v1") $modes (not (has "InPlaceOrRecreate" $modes)) -}}
{{- $mode = "Recreate" -}}
{{- end -}}
{{- end -}}
{{- $mode -}}
{{- end }}

{{/*
Labels of the node-agent objects.
*/}}
{{- define "kube-accelerator-health-operator.nodeAgent.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: node-agent
{{- end }}

{{/*
Selector labels of the node-agent objects.
*/}}
{{- define "kube-accelerator-health-operator.nodeAgent.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: node-agent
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
The name of the MutatingWebhookConfiguration of the preflight webhook, whose entry each apiserver writes.
*/}}
{{- define "kube-accelerator-health-operator.preflightWebhook" -}}
{{ .Release.Namespace }}-preflight
{{- end }}

{{/*
The unix socket of the incident relay of the node-agent on each node, which each preflight check gets.
*/}}
{{- define "kube-accelerator-health-operator.incidentRelaySocket" -}}
{{ trimSuffix "/" .Values.nodeAgent.incidentRelay.hostDir }}/incident-service.sock
{{- end }}

{{/*
"true" in the MongoDB mode. Else "".
*/}}
{{- define "kube-accelerator-health-operator.mongoDB" -}}
{{- if .Values.apiserver.mongodb.enabled }}
{{- true }}
{{- end }}
{{- end }}

{{/*
"true" in the PostgreSQL mode. Else "".
*/}}
{{- define "kube-accelerator-health-operator.postgreSQL" -}}
{{- if .Values.apiserver.postgresql.enabled }}
{{- true }}
{{- end }}
{{- end }}

{{/*
"true" in a database mode, MongoDB or PostgreSQL, where the apiserver serves the Incidents and the IncidentReports.
Else "", the CRD mode. The chart refuses the two database modes together.
*/}}
{{- define "kube-accelerator-health-operator.databaseMode" -}}
{{- $mongoDB := include "kube-accelerator-health-operator.mongoDB" . }}
{{- $postgreSQL := include "kube-accelerator-health-operator.postgreSQL" . }}
{{- if and $mongoDB $postgreSQL }}
{{- fail "apiserver.mongodb.enabled and apiserver.postgresql.enabled exclude each other" }}
{{- end }}
{{- if or $mongoDB $postgreSQL }}
{{- true }}
{{- end }}
{{- end }}

{{/*
"true" when apiserver.incidentWebhook.enabled turns on the webhook of the Incidents in the CRD mode. Else "". A database
mode refuses the value: the apiserver checks the Incidents itself.
*/}}
{{- define "kube-accelerator-health-operator.incidentWebhook" -}}
{{- if .Values.apiserver.incidentWebhook.enabled }}
{{- if include "kube-accelerator-health-operator.databaseMode" . }}
{{- fail "apiserver.incidentWebhook.enabled needs the CRD mode: a database mode checks the Incidents in the apiserver" }}
{{- end }}
{{- true }}
{{- end }}
{{- end }}

{{/*
The API group of the IncidentReports: the group of the apiserver in a database mode, else the group of the CRDs.
*/}}
{{- define "kube-accelerator-health-operator.reportsGroup" -}}
{{- if include "kube-accelerator-health-operator.databaseMode" . -}}
api.accelerator-health.node.x-k8s.io
{{- else -}}
accelerator-health.node.x-k8s.io
{{- end }}
{{- end }}

{{/*
The API groups of the Incidents in the RBAC rules: the group of the CRD, and in a database mode the group of the apiserver.
*/}}
{{- define "kube-accelerator-health-operator.incidentGroups" -}}
- accelerator-health.node.x-k8s.io
{{- if include "kube-accelerator-health-operator.databaseMode" . }}
- api.accelerator-health.node.x-k8s.io
{{- end }}
{{- end }}

{{/*
The path of the tracing configuration in the pods, from the ConfigMap tracing.
*/}}
{{- define "kube-accelerator-health-operator.tracingFile" -}}
/etc/accelerator-health/tracing/tracing.yaml
{{- end }}

{{/*
The volume mount of the tracing configuration, in a list of volumeMounts.
*/}}
{{- define "kube-accelerator-health-operator.tracingMount" -}}
- name: tracing
  mountPath: /etc/accelerator-health/tracing
  readOnly: true
{{- end }}

{{/*
The volume of the tracing configuration, in a list of volumes.
*/}}
{{- define "kube-accelerator-health-operator.tracingVolume" -}}
- name: tracing
  configMap:
    name: tracing
{{- end }}
