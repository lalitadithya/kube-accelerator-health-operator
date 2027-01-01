{{- define "kube-accelerator-health-operator.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "kube-accelerator-health-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "kube-accelerator-health-operator.controllerManager.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: controller-manager
{{- end }}

{{- define "kube-accelerator-health-operator.controllerManager.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: controller-manager
{{- end }}

{{- define "kube-accelerator-health-operator.controllers" -}}
quarantine drainer logcollector remediation validation newnode newnodegate preflight incident
{{- if include "kube-accelerator-health-operator.reportReaper" . }} incidentreport{{ end }}
{{- end }}

{{- define "kube-accelerator-health-operator.reportReaper" -}}
{{- if and .Values.apiserver.history.enabled (eq .Values.apiserver.history.storage "crd") }}true{{ end }}
{{- end }}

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

{{- define "kube-accelerator-health-operator.nodeAgent.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: node-agent
{{- end }}

{{- define "kube-accelerator-health-operator.nodeAgent.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: node-agent
{{- end }}

{{- define "kube-accelerator-health-operator.apiserver.labels" -}}
{{ include "kube-accelerator-health-operator.labels" . }}
app.kubernetes.io/component: apiserver
{{- end }}

{{- define "kube-accelerator-health-operator.apiserver.selectorLabels" -}}
{{ include "kube-accelerator-health-operator.selectorLabels" . }}
app.kubernetes.io/component: apiserver
{{- end }}

{{- define "kube-accelerator-health-operator.preflightWebhook" -}}
{{ .Release.Namespace }}-preflight
{{- end }}

{{- define "kube-accelerator-health-operator.incidentRelaySocket" -}}
{{ trimSuffix "/" .Values.nodeAgent.incidentRelay.hostDir }}/incident-service.sock
{{- end }}

{{- define "kube-accelerator-health-operator.mongoDB" -}}
{{- if .Values.apiserver.mongodb.enabled }}
{{- true }}
{{- end }}
{{- end }}

{{- define "kube-accelerator-health-operator.postgreSQL" -}}
{{- if .Values.apiserver.postgresql.enabled }}
{{- true }}
{{- end }}
{{- end }}

{{- define "kube-accelerator-health-operator.database" -}}
{{- $mongoDB := include "kube-accelerator-health-operator.mongoDB" . }}
{{- $postgreSQL := include "kube-accelerator-health-operator.postgreSQL" . }}
{{- if and $mongoDB $postgreSQL }}
{{- fail "apiserver.mongodb.enabled and apiserver.postgresql.enabled exclude each other" }}
{{- end }}
{{- if or $mongoDB $postgreSQL }}
{{- true }}
{{- end }}
{{- end }}

{{- define "kube-accelerator-health-operator.incidentsInDatabase" -}}
{{- $storage := .Values.apiserver.incidents.storage }}
{{- if not (has $storage (list "crd" "database")) }}
{{- fail (printf "apiserver.incidents.storage must be crd or database, not %q" $storage) }}
{{- end }}
{{- if eq $storage "database" }}
{{- if not (include "kube-accelerator-health-operator.mongoDB" .) }}
{{- fail "apiserver.incidents.storage database needs apiserver.mongodb.enabled: PostgreSQL keeps only the IncidentReports of apiserver.history.storage database" }}
{{- end }}
{{- true }}
{{- end }}
{{- end }}

{{- define "kube-accelerator-health-operator.historyStorage" -}}
{{- if .Values.apiserver.history.enabled }}
{{- $storage := .Values.apiserver.history.storage }}
{{- if not (has $storage (list "crd" "database")) }}
{{- fail (printf "apiserver.history.storage must be crd or database with apiserver.history.enabled, not %q" $storage) }}
{{- end }}
{{- if and (eq $storage "database") (not (include "kube-accelerator-health-operator.database" .)) }}
{{- fail "apiserver.history.storage database needs apiserver.mongodb.enabled or apiserver.postgresql.enabled" }}
{{- end }}
{{- if and (eq $storage "crd") (include "kube-accelerator-health-operator.incidentsInDatabase" .) }}
{{- fail "apiserver.history.storage crd needs apiserver.incidents.storage crd: the history of the Incidents of a database is in the database" }}
{{- end }}
{{- $storage }}
{{- end }}
{{- end }}

{{- define "kube-accelerator-health-operator.databaseAPI" -}}
{{- $incidents := include "kube-accelerator-health-operator.incidentsInDatabase" . }}
{{- $reports := eq (include "kube-accelerator-health-operator.historyStorage" .) "database" }}
{{- if include "kube-accelerator-health-operator.database" . }}
{{- if not (or $incidents $reports) }}
{{- fail "apiserver.mongodb.enabled and apiserver.postgresql.enabled need apiserver.incidents.storage database or apiserver.history.storage database" }}
{{- end }}
{{- true }}
{{- end }}
{{- end }}


{{- define "kube-accelerator-health-operator.reportsGroup" -}}
{{- if eq (include "kube-accelerator-health-operator.historyStorage" .) "database" -}}
api.accelerator-health.node.x-k8s.io
{{- else -}}
accelerator-health.node.x-k8s.io
{{- end }}
{{- end }}

{{- define "kube-accelerator-health-operator.incidentGroups" -}}
- accelerator-health.node.x-k8s.io
{{- if include "kube-accelerator-health-operator.incidentsInDatabase" . }}
- api.accelerator-health.node.x-k8s.io
{{- end }}
{{- end }}

{{- define "kube-accelerator-health-operator.tracingFile" -}}
/etc/accelerator-health/tracing/tracing.yaml
{{- end }}

{{- define "kube-accelerator-health-operator.tracingMount" -}}
- name: tracing
  mountPath: /etc/accelerator-health/tracing
  readOnly: true
{{- end }}

{{- define "kube-accelerator-health-operator.tracingVolume" -}}
- name: tracing
  configMap:
    name: tracing
{{- end }}
