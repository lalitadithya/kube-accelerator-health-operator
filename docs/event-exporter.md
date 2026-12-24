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
| `IncidentReport`s | Each incident of each call, as the agent sent it, after the override rules. Turn the history on. | Watch in the CRD mode. List in a database mode. |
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

1. In the CRD mode, watch the `IncidentReport`s, and send each new report.
2. In a database mode, the `IncidentReport`s serve no watch. List them in pages at a period, and send each report
   that you did not send before.
3. Keep the names of the sent reports, or the time of the newest one. Then a restart does not send them again.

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

In the CRD mode:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: incident-exporter
rules:
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["incidents", "incidentreports"]
  verbs: ["get", "list", "watch"]
```

In a database mode, use the group `api.accelerator-health.node.x-k8s.io`.

## Rules of an Exporter

- **Read only**: an exporter never writes an `Incident` or a report.
- **Send at least once**: send a report again after a failed send. Use the name of the report so that the receiver can
  drop a copy.
- **Back off**: wait longer after each failed send to your system.
- **Watch the cost**: a list of all the reports of a large cluster is large. List in pages with `limit`.

## Known Limits

- In a database mode, the `IncidentReport`s serve no watch. An exporter lists them at a period.
- No component deletes the reports. In the CRD mode, delete the old reports after their export.
