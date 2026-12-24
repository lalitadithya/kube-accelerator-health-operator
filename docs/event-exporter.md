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
| Node conditions | The open failures of each node, such as `NodeFailed`. | Watch the `Node`s, or use kube-state-metrics. |
| Events | A `Warning` Event of each failed pass of a stage, on the `Incident`. | Watch the Events of the namespace `default`. |

The API group of the `Incident`s and the `IncidentReport`s depends on the storage mode:

| Mode | API group |
| --- | --- |
| CRD | `accelerator-health.node.x-k8s.io` |
| MongoDB or PostgreSQL | `api.accelerator-health.node.x-k8s.io` |

## How It Works

### Export the Reports

With the history on, the apiserver creates one `IncidentReport` for each incident of each call. A report never
changes, and its name is a new UUID. Thus an exporter sends each report once:

1. List the `IncidentReport`s in pages with `limit`, and keep the `resourceVersion` of the list. In a database mode,
   the largest page has 1,000 reports. A list with no `limit` of more than 1,000 reports gets `400 BadRequest`.
2. Watch the `IncidentReport`s from that `resourceVersion`, and send each new report. The watch gets each report that
   the apiserver creates after the list.
3. When the watch ends, watch again from the `resourceVersion` of the last report that you got.
4. When the watch gets `410 Gone` with the reason `Expired`, list again, and watch from the new `resourceVersion`.
5. Keep the names of the sent reports, or the time of the newest one. Then a restart does not send them again.

An informer of client-go does the steps 1 to 4. In a database mode, the apiserver refuses the watch list of the
informer, so the informer lists, then watches. After a first list of one page, the informer lists again with no
`limit`. With more than 1,000 reports, that list gets `400 BadRequest`. Thus set a `limit` in each list of the informer,
with the option `WithTweakListOptions` of the informer factory. A history of 1,000 reports or fewer does not need it.

### Watch in a Database Mode

In the MongoDB and the PostgreSQL modes, the apiserver serves the watch of the reports from the database. It has no
watch cache:

- The database keeps a short history of the reports. PostgreSQL keeps the events of the last 5 minutes. MongoDB keeps
  the cluster times of the last 1024 revisions. A watch from an older `resourceVersion` gets `410 Gone`.
- A watch needs the `resourceVersion` of a list. A watch with no `resourceVersion`, with `0`, or with
  `sendInitialEvents` gets `400 BadRequest`, because it asks for initial events. The history has no retention, so the
  initial events could send each report. `kubectl get incidentreports --watch` works, because it lists first.
- A watch sends no bookmarks.
- A watch with a label or field selector sends only the reports that the selector selects.
- Each watch holds a connection to the database. Each replica of the apiserver serves at most
  `apiserver.history.maxWatches` watches of the reports, 10 by default. Over the limit, a watch gets
  `429 TooManyRequests` with a `Retry-After` of 1 second.

### Export the State

To send the changes of the failures, watch the `Incident`s:

- An impact with `resolved: false` is an open failure of its entity.
- The conditions of the status tell the progress of each stage.
- The incident controller deletes an `Incident` after the release of its node. Send the end of the failures before the
  delete, or keep the last state that you read.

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
`IncidentReport`s. It uses the API group of the mode. The `ClusterRole`s `view`, `edit` and `admin` include it. Bind it to
the exporter:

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

To watch the `Incident`s, add a `ClusterRole` of your own. In a database mode, use the group
`api.accelerator-health.node.x-k8s.io`:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: incident-exporter
rules:
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["incidents"]
  verbs: ["get", "list", "watch"]
```

## Rules of an Exporter

- **Read only**: an exporter never writes an `Incident` or a report.
- **Send at least once**: send a report again after a failed send. Use the name of the report so that the receiver can
  drop a copy.
- **Back off**: wait longer after each failed send to your system.
- **Watch the cost**: a list of all the reports of a large cluster is large. List in pages with `limit`, and keep one
  watch open.

## Known Limits

- In a database mode, a watch of the `IncidentReport`s needs the `resourceVersion` of a list, and sends no initial
  events. A watch from a `resourceVersion` that the database no longer keeps gets `410 Gone`.
- No component deletes the reports. In the CRD mode, delete the old reports after their export.
