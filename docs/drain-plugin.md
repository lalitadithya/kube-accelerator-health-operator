# Write a Drain Plugin

## Overview

A drain plugin moves the pods that the drain stage cannot move itself. Some workloads have a scheduler of their own,
such as a Slurm cluster in Kubernetes. An eviction of their pods does not tell that scheduler to stop its jobs first.

A pod policy with the mode `External` gives such pods to a drain plugin. The drain stage creates a `DrainRequest` with
the pods. Your plugin drains them in the way of its scheduler, and sets the condition `DrainComplete`.

### Why Do You Need This?

- **Graceful job ends**: the scheduler of the workload can stop or move its jobs before their pods go.
- **The right state**: the scheduler marks its node as drained, so it sends no new job to it.
- **One drain**: the drain stage waits for your plugin, and moves the other pods of the node itself.

## How It Works

1. The drain stage gives each pod the mode of the first pod policy that selects it.
2. It creates one `DrainRequest` for the pods of the mode `External`, in the namespace of the release.
3. It moves the other pods of the node itself.
4. Your plugin drains the pods of the request, and sets `DrainComplete` to `True`.
5. The drain stage sets `Drained` to `True` when the request is complete and no other selected pod is left.

A node has one `DrainRequest`: `drain-<node>`. Each plan of the drain uses this name in turn. A new plan, such as an
escalation to the whole node, waits for the end of the old request. When the new plan has pods for the plugin, the stage
then deletes the old request. It creates the request of the new plan with the same name.

## The DrainRequest

A `DrainRequest` is a namespaced custom resource of the group `accelerator-health.node.x-k8s.io`:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: DrainRequest
metadata:
  name: drain-slurm-node-17
  namespace: kube-accelerator-health-operator
  annotations:
    accelerator-health.node.x-k8s.io/drain-plan: 7f9a1be09cfe2c9c
  ownerReferences:
  - apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: Incident
    name: slurm-node-17
    controller: true
spec:
  incidentRef:
    apiGroup: accelerator-health.node.x-k8s.io
    kind: Incident
    name: slurm-node-17
  nodeName: slurm-node-17
  pods:
    slurm:
    - slurm-worker-slurm-node-17
```

| Field | Description |
| --- | --- |
| `metadata.name` | `drain-<node>`: the one request of the node, which each plan of the drain uses in turn. |
| `metadata.annotations` | `accelerator-health.node.x-k8s.io/drain-plan`: a hash of the type, the devices and the revision of the plan. A repeated failure gets a new request with the same name. |
| `spec.incidentRef` | The `Incident` of the drain: its API group, the kind `Incident`, and its name, which is the name of the node. |
| `spec.nodeName` | The node to drain. |
| `spec.pods` | The pods of the mode `External`, by namespace. |

The API group of `spec.incidentRef` is the group that serves the Incidents. It is `accelerator-health.node.x-k8s.io`
when the Incidents are custom resources, and `api.accelerator-health.node.x-k8s.io` when the apiserver keeps them in
its database. Get the `Incident` of the reference to read the failure: the reason and the recovery ladder of each
impact.

## Report the End

Set the condition `DrainComplete` to `True` in the status subresource when the pods left the node:

```yaml
status:
  conditions:
  - type: DrainComplete
    status: "True"
    reason: DrainComplete
    message: All Slurm pods drained successfully
    lastTransitionTime: "2026-12-15T10:20:00Z"
```

The drain stage reads only this condition. Until it is `True`, `Drained` stays `False` with the reason `InProgress`.
When no other pod is left, the message is `Waiting for the DrainRequest <namespace>/<name>`. A plugin that cannot
drain leaves the condition `False`, with the cause in its message.

## Rules of a Plugin

- **Drain the listed pods**: drain only the pods of `spec.pods`.
- **Be idempotent**: a restart of the plugin must not drain the node twice.
- **Do not delete requests**: the `Incident` owns each request. The garbage collector deletes it with the `Incident`.
  The drain stage deletes a complete request when a new plan needs the name. A plugin that keeps state for a request
  keys it with the UID of the request, not with its name.
- **Watch one namespace**: the requests are in the namespace of the release, the flag `--drain-request-namespace` of
  the controller-manager.

## RBAC

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: slurm-drain-plugin
  namespace: kube-accelerator-health-operator
rules:
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["drainrequests"]
  verbs: ["get", "list", "watch"]
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["drainrequests/status"]
  verbs: ["get", "patch", "update"]
---
# The Incidents are cluster-scoped: a ClusterRole gives the read of the Incident of a request, in each group.
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: slurm-drain-plugin-incidents
rules:
- apiGroups: ["accelerator-health.node.x-k8s.io", "api.accelerator-health.node.x-k8s.io"]
  resources: ["incidents"]
  verbs: ["get"]
```

## Configure the Drain

Give the pods of the plugin the mode `External` in the drain policy of a rule:

```yaml
drain:
  enabled: true
  podPolicies:
  - namespaces: ["slurm"]
    mode: External
  - mode: Evict
```

See [Drain](drainer.md#external-drain).
