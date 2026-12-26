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

One `DrainRequest` of an `Incident` runs at a time. A new plan, such as an escalation to the whole node, can need a new
request. The stage creates it after the end of the old request.

## The DrainRequest

A `DrainRequest` is a namespaced custom resource of the group `accelerator-health.node.x-k8s.io`:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: DrainRequest
metadata:
  name: drain-slurm-node-17-7f9a1be09cfe2c9c
  namespace: kube-accelerator-health-operator
  ownerReferences:
  - apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: Incident
    name: slurm-node-17
    controller: true
spec:
  nodeName: slurm-node-17
  checkName: DeviceFellOffBus
  recommendedAction: REBOOT
  healthEventID: slurm-node-17
  entitiesImpacted:
  - type: Node
    value: slurm-node-17
  podsToDrain:
    slurm:
    - slurm-worker-slurm-node-17
```

| Field | Description |
| --- | --- |
| `metadata.name` | `drain-<node>-<hash>`: a hash of the `Incident`, and of the type, the devices and the occurrence of the plan. A repeated failure gets a new request. |
| `spec.nodeName` | The node to drain. |
| `spec.checkName` | The reason of the first open impact of the entry. |
| `spec.recommendedAction` | The action of the first recovery step of that impact. |
| `spec.healthEventID` | The name of the `Incident`. |
| `spec.entitiesImpacted` | The entities of the entry: the kind and the ID or name of each. |
| `spec.podsToDrain` | The pods of the mode `External`, by namespace. |

The fields have the names of the `DrainRequest` of the Slinky drainer of NVSentinel, but the API group is different.
To use such a plugin, change its API group to `accelerator-health.node.x-k8s.io`.

## Report the End

Set the condition `DrainComplete` to `True` in the status subresource when the pods left the node:

```yaml
status:
  conditions:
  - type: DrainComplete
    status: "True"
    reason: DrainComplete
    message: All Slinky pods drained successfully
    lastTransitionTime: "2026-12-15T10:20:00Z"
```

The drain stage reads only this condition. Until it is `True`, `Drained` stays `False` with the reason `InProgress`.
When no other pod is left, the message is `Waiting for the DrainRequest <namespace>/<name>`. A plugin that cannot
drain leaves the condition `False`, with the cause in its message.

## Rules of a Plugin

- **Drain the listed pods**: drain only the pods of `spec.podsToDrain`.
- **Be idempotent**: a restart of the plugin must not drain the node twice.
- **Do not delete requests**: the `Incident` owns each request. The garbage collector deletes it with the `Incident`.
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
```

## Configure the Drain

Give the pods of the plugin the mode `External` in the drain section of a rule:

```yaml
drain:
  enabled: true
  policies:
  - namespaces: ["slurm"]
    mode: External
  - mode: Evict
```

See [Drain](drainer.md#external-drain).
