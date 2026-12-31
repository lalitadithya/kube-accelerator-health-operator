# Write an Exporter

## Overview

An exporter sends the failures of the pipeline to a system of your own, such as a ticket system. The pipeline has no
exporter of its own. It keeps its data in Kubernetes objects, and an exporter reads them with the Kubernetes API.

### Why Do You Need This?

- **Fleet analysis**: find the devices, the nodes and the racks that fail the most.
- **Tickets**: open a ticket for each failure that needs a person.
- **Long history**: keep the reports for longer than the cluster keeps them.

## What an Exporter Can Read

| Source | What it holds | How to read it |
| --- | --- | --- |
| `IncidentReport`s | Each incident of each call, as the agent sent it, after the override rules. Turn the history on. | List, then watch from the `resourceVersion` of the list. |
| `Incident`s | The current failures of each node, and the progress of each stage. | Watch in each mode. |
| Metrics | The unresolved failures and the state of the pipeline of each node: `accelerator_health_incident_entry_unresolved` and `accelerator_health_incident_state`. | Query your Prometheus. |
| Events | The `Warning` Events of the failed reconciles. The Events of the condition changes of the stages and of the validation. They are on the object of the reconcile, and a sample at scale. | Watch the Events of the namespace `default`. The Events of a gang ConfigMap are in its namespace. |

The API group of the `Incident`s and the `IncidentReport`s depends on the storage mode. See
[Storage Modes](external-datastore.md):

| Mode | API group of the `Incident`s | API group of the `IncidentReport`s |
| --- | --- | --- |
| CRD | `accelerator-health.node.x-k8s.io` | `accelerator-health.node.x-k8s.io` |
| History | `accelerator-health.node.x-k8s.io` | `api.accelerator-health.node.x-k8s.io` |
| Database: MongoDB | `api.accelerator-health.node.x-k8s.io` | `api.accelerator-health.node.x-k8s.io` |

## How It Works

### Export the Reports

With the history on, the apiserver creates one `IncidentReport` for each incident of each call. A report never
changes, and its name is a new UUIDv7. A list gives the reports in the order of their names, not in the order of their
creation. Thus a time filter can skip a report that the apiserver created late. To send each report once:

1. List the first page of the `IncidentReport`s with `limit` and no time filter, and keep its `resourceVersion`. For
   the reports of a database, the largest page has 1,000 reports. A list with no `limit` of more than 1,000 reports
   gets `400 BadRequest`.
2. At once, watch the `IncidentReport`s from the `resourceVersion` of the first page. Keep each report of the watch in
   durable storage. The watch gets each report that the apiserver creates after the first page.
3. List the other pages. Send each report of the list whose name you did not send before. After each delivery, keep
   the name of the report.
4. Then send the stored reports of the watch, and each new report of the watch. Drop each copy by its name.
5. Keep the `resourceVersion` of a report of the watch as your checkpoint only after its delivery.
6. When the watch ends, or after a restart, watch again from the checkpoint.
7. When the watch gets `410 Gone` with the reason `Expired`, go back to step 1.

The list of a large history can take longer than the history of the watch: 5 minutes in PostgreSQL. A watch
that starts after the whole list then gets `410 Gone` each time, and the export never gets to the live reports. Thus
start the watch after the first page.

Keep the names of the sent reports for the time that the history keeps the reports. A receiver that drops a copy by
the name also stops a second send.

An informer of client-go lists, watches and lists again after `410 Gone`. It keeps no checkpoint, so after a restart it
lists each report again: send only the reports whose names you did not send.

For the reports of a database, the apiserver refuses the watch list of the informer, so the informer lists, then
watches. After a first list of one page, the informer lists again with no `limit`. With more than 1,000 reports, that
list gets `400 BadRequest`. Thus set a `limit` in each list of the informer, with the option `WithTweakListOptions` of
the informer factory. A history of 1,000 reports or fewer does not need it.

### Watch of a Database

In the history and the database modes, the apiserver serves the watch of the reports from the database. It has no
watch cache of the reports:

- The database keeps a short history of the reports. PostgreSQL keeps the events of the last 5 minutes. MongoDB keeps
  the cluster times of the last 1024 revisions. A watch from an older `resourceVersion` gets `410 Gone`.
- A watch needs the `resourceVersion` of a list. A watch with no `resourceVersion`, with `0`, or with
  `sendInitialEvents` gets `400 BadRequest`, because it asks for initial events. The initial events could send each
  report of the retention. `kubectl get incidentreports --watch` works, because it lists first.
- The retention deletes the old reports with no `DELETED` event. An exporter sees the delete only when it lists again.
  Export the reports before the end of the retention. See [Retention](apiserver.md#retention).
- A watch sends no bookmarks.
- A watch with a label or field selector sends only the reports that the selector selects.
- Each watch holds a connection to the database. Each replica of the apiserver serves at most
  `apiserver.history.maxWatches` watches of the reports, 10 by default. Over the limit, a watch gets
  `429 TooManyRequests` with a `Retry-After` of 1 second.

### Export the State

To send the changes of the failures, watch the `Incident`s:

- An impact with `resolved: false` is an unresolved failure of its entity.
- The conditions of the status tell the progress of each stage.
- The incident controller deletes an `Incident` after the unquarantine of its node. Send the resolve of the impacts
  before the delete, or keep the last state that you read.

## Example Format

An exporter chooses its own format. This example maps a report to a CloudEvent:

```json
{
  "specversion": "1.0",
  "type": "io.x-k8s.node.accelerator-health.incidentreport",
  "source": "kube-accelerator-health-operator/my-cluster",
  "id": "6b0e7d3c-1f42-4a8e-9c55-2d71f0a3b9e4",
  "time": "2026-12-15T10:05:00Z",
  "subject": "gpu-node-17",
  "data": {
    "node": "gpu-node-17",
    "agent": "gpu-health/gpu-health-check",
    "reason": "GpuXidError",
    "status": "CRITICAL",
    "impacts": [{"scope": "DEVICE", "componentKind": "gpu", "id": "GPU-0"}],
    "recoveryLadder": [{"scope": "DEVICE", "action": "COMPONENT_RESET"}]
  }
}
```

Use the name of the report as the `id`. A receiver then drops a report that the exporter sends again.

## RBAC

The `ClusterRole` `<namespace>-apiserver-reader` of the chart gives `get`, `list` and `watch` of the
`IncidentReport`s. It uses the API group of the reports of the mode. The `ClusterRole`s `view`, `edit` and `admin`
include it. Bind it to the exporter:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: incident-exporter-reports
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: kube-accelerator-health-operator-apiserver-reader
subjects:
- kind: ServiceAccount
  name: incident-exporter
  namespace: incident-exporter
```

To watch the `Incident`s, add a `ClusterRole` of your own, and bind it to the exporter. In the database mode, use the
group `api.accelerator-health.node.x-k8s.io`:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: incident-exporter
rules:
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["incidents"]
  verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: incident-exporter-incidents
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: incident-exporter
subjects:
- kind: ServiceAccount
  name: incident-exporter
  namespace: incident-exporter
```

Check the rights of the exporter:

```bash
kubectl auth can-i watch incidentreports.accelerator-health.node.x-k8s.io --as=system:serviceaccount:incident-exporter:incident-exporter
kubectl auth can-i watch incidents.accelerator-health.node.x-k8s.io --as=system:serviceaccount:incident-exporter:incident-exporter
```

Each command prints `yes`. Use the group of each resource of the mode in the commands:
`api.accelerator-health.node.x-k8s.io` for the reports of the history and the database modes, and for the `Incident`s
of the database mode.

## Rules of an Exporter

- **Read only**: an exporter never writes an `Incident` or a report.
- **Send at least once**: send a report again after a failed send. Use the name of the report so that the receiver can
  drop a copy. Keep a checkpoint only after the delivery.
- **Back off**: wait longer after each failed send to your system.
- **Watch the cost**: a list of all the reports of a large cluster is large. List in pages with `limit`, and keep one
  watch open.

## Known Limits

- For the reports of a database, a watch of the `IncidentReport`s needs the `resourceVersion` of a list, and sends no
  initial events. A watch from a `resourceVersion` that the database no longer keeps gets `410 Gone`.
- For the reports of a database, the storage deletes the reports after `apiserver.history.retention`, one week by
  default. In the CRD mode, the incidentreport controller deletes each report one hour after its creation. Export each
  report before that time.
