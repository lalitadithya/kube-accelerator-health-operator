# Integrations

The pipeline shows the failures of the nodes through standard Kubernetes objects, and takes plugins at its edges. This
document shows how your schedulers, monitors and repair systems work with it.

## Integration Model

The integration has six parts:

1. **Is a node bad?** Check the [cordon, the taints and the state label](#1-is-a-node-bad-check-the-quarantine).
   - The quarantine stage cordons, taints or labels a failed node, as the `PipelinePolicy` says.
   - Use these marks for the decisions of a scheduler and of your automation.
2. **Why is a node bad?** Check the [Node conditions](#2-why-is-a-node-bad-check-the-node-conditions).
   - With the flag `--incident-node-conditions`, the incident controller writes a Node condition for each type of
     failure, such as `NodeFailed`.
   - Use the conditions for monitors, alerts and dashboards.
3. **Can I use my own repair?** Write a [remediation plugin](#3-can-i-use-my-own-repair-write-a-remediation-plugin).
   - The remediation stage asks for each recovery action in a `RemediationRequest`.
4. **How do I change the drain?** Configure the [pod policies](#4-how-do-i-change-the-drain-configure-the-pod-policies).
   - Each pod policy gives a mode to the pods that it selects.
5. **Do the pods need checks before they start?** Turn on
   [Preflight](#5-do-the-pods-need-checks-before-they-start-turn-on-preflight).
6. **How do I report a failure?** Write an [agent](#6-how-do-i-report-a-failure-write-an-agent).

## Quick Start

The state label and the Node conditions need the flags `--incident-node-state-label` and `--incident-node-conditions`
of the incident controller: the chart values `controllerManager.incident.nodeStateLabel` and
`controllerManager.incident.nodeConditions`. Both are off by default.

**For decisions of a scheduler:**

```shell
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
kubectl get nodes --field-selector spec.unschedulable=true
```

**For monitors:**

```shell
kubectl get nodes -o json | jq -r '.items[]
  | select(.status.conditions[]? | select(.type == "NodeFailed" and .status == "True"))
  | .metadata.name'
```

**For the details of a failure:**

```shell
kubectl get incidents
kubectl get incident <node> -o yaml
kubectl describe incident <node>
```

## Architecture

For more detail, see [Data Flow](DATA_FLOW.md). The pipeline answers a failure in these steps:

1. **Detection**: your agents find a failure, and report it to the apiserver.
2. **Record**: the apiserver writes the failure into the `Incident` of the node.
3. **Quarantine**: the quarantine stage cordons, taints or labels the node.
4. **Evacuation**: the drain stage moves the workloads of the node.
5. **Logs**: the log collection stage collects the logs of the node in a pod.
6. **Remediation**: the remediation stage asks your plugin for a repair, and then tests the node.
7. **Release**: the quarantine stage releases the node after its tests pass.

```text
┌──────────────────────┐
│ Agents               │ Find failures, report incidents
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ apiserver            │ Writes the Incident of the node
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ Quarantine           │ Cordon, taint, label (the node is bad)
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ Drain                │ Move the workloads, per pod policy
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ Log collection       │ Collect the logs of the node
└──────────┬───────────┘
           ▼
┌──────────────────────┐
│ Remediation          │ RemediationRequest to your plugin, then tests
└──────────────────────┘
```

## 1. Is a Node Bad? Check the Quarantine

**Use the marks of the quarantine for the decisions of a scheduler and of your automation.**

Each rule of a `PipelinePolicy` chooses the marks of its quarantine:

| Mark | Set by | Use |
| --- | --- | --- |
| Cordon | `quarantine.cordon: {}` | The scheduler sends no new pod to the node. |
| Taint | `quarantine.taint` | A pod with a toleration can still run on the node. The effect is `NoSchedule` or `PreferNoSchedule`. |
| Label | `quarantine.label` | Your tools select the quarantined nodes by label. |
| State label | The incident controller with `--incident-node-state-label`, while the quarantine holds | `accelerator-health.node.x-k8s.io/state` shows the stage of the pipeline. |

Someone else can also cordon a node. To know that the pipeline quarantined a node, read its state label, or its
`Incident`.

### Configure a Taint

This quarantine has a taint and no cordon:

```yaml
quarantine:
  enabled: true
  taint:
    key: example.com/accelerator-failed
    value: "true"
    effect: NoSchedule
```

A pod that must run on a failed node, such as a pod of a repair, tolerates the taint:

```yaml
tolerations:
- key: example.com/accelerator-failed
  operator: Equal
  value: "true"
  effect: NoSchedule
```

A toleration of the taint of the quarantine does not let a pod pass a cordon. On a cordoned node, the scheduler places
only a pod that also tolerates the taint `node.kubernetes.io/unschedulable`. Thus quarantine with a taint and no cordon
when such pods must run on the node.

The CRD refuses the effect `NoExecute`: only the drain stage moves the pods of a node.

### Integration Patterns

**Find the nodes with a taint of the pipeline:**

```shell
kubectl get nodes -o json | jq -r '.items[]
  | select(.spec.taints[]? | select(.key == "example.com/accelerator-failed"))
  | .metadata.name'
```

**Find the nodes in each state:**

```shell
kubectl get nodes -l accelerator-health.node.x-k8s.io/state=remediation-failed
```

## 2. Why Is a Node Bad? Check the Node Conditions

**Use the Node conditions for monitors, alerts and dashboards.**

The marks of the quarantine tell you that a node is bad. The Node conditions tell you why. With the flag
`--incident-node-conditions`, the incident controller writes one condition for each type of entry of the `Incident`:

| Condition | Description |
| --- | --- |
| `NodeFailed` | A failure of the node, or of a device whose first recovery step acts on the node. |
| `NodeDegraded` | A degradation of the node, or of a device whose first recovery step acts on the node. |
| `DeviceFailed` | A failure of a device, such as a GPU. |
| `DeviceDegraded` | A degradation of a device. |

| Status | Reason | Description |
| --- | --- | --- |
| `True` | `FailureOpen` | An impact of the type is open. The message lists the open impacts. |
| `False` | `FailureResolved` | The agents resolved each impact of the type. The message is `Resolved`. |

The message lists each open impact as `<kind> <match>: <reason> (recovery: <first action>)`:

```yaml
conditions:
- type: DeviceFailed
  status: "True"
  reason: FailureOpen
  message: "gpu GPU-0: GpuXidError (recovery: COMPONENT_RESET)"
```

See [Incident Controller](incident-controller.md#node-conditions).

### Monitor with kube-state-metrics

[kube-state-metrics](https://github.com/kubernetes/kube-state-metrics) shows the Node conditions as Prometheus metrics:

```promql
# The nodes with an open failure
kube_node_status_condition{condition=~"NodeFailed|DeviceFailed",status="true"} == 1

# The count of the nodes with an open failure or degradation
count(count by (node) (kube_node_status_condition{condition=~"(Node|Device)(Failed|Degraded)",status="true"} == 1))
```

```yaml
- alert: AcceleratorNodeFailed
  expr: kube_node_status_condition{condition="NodeFailed",status="true"} == 1
  for: 5m
  labels:
    severity: critical
  annotations:
    summary: "Node {{ $labels.node }} has an open failure"
```

The pipeline also has metrics of its own. See [Metrics](METRICS.md).

### Read the Events of a Stage

The controllers write Events on the `Incident`. The Events of an `Incident` are in the namespace `default`:

```shell
kubectl describe incident <node>
kubectl get events -n default --field-selector involvedObject.kind=Incident
```

A stage writes an Event when its pass gives the condition of the stage a new status or reason. A change to the reason
`Failed` gives a `Warning` Event, so that `type=Warning` selects each failure. Each other change gives a `Normal` Event.
The message of the Event is the message of the condition. When the condition names a changed object, such as a log
pod, the Event names it too:

| Condition | Status and reason | Event type | Event reason |
| --- | --- | --- | --- |
| `Quarantined` | `False`, `InProgress` | `Normal` | `QuarantineInProgress` |
| `Quarantined` | `True`, `Succeeded` | `Normal` | `Quarantined` |
| `Quarantined` | `False`, `Unquarantined` | `Normal` | `Unquarantined` |
| `Drained` | `False`, `InProgress` | `Normal` | `DrainInProgress` |
| `Drained` | `True`, `Succeeded` | `Normal` | `Drained` |
| `Drained` | `False`, `Failed` | `Warning` | `DrainFailed` |
| `Drained` | `False`, `Stopped` | `Normal` | `DrainStopped` |
| `LogCollected` | `False`, `InProgress` | `Normal` | `LogCollectionInProgress` |
| `LogCollected` | `True`, `Succeeded` | `Normal` | `LogsCollected` |
| `Remediated` | `False`, `InProgress` | `Normal` | `RemediationInProgress` |
| `Remediated` | `True`, `Succeeded` | `Normal` | `Remediated` |
| `Remediated` | `False`, `Failed` | `Warning` | `RemediationFailed` |

These actions change no status and no reason, so they write no Event of a change:

- A new message with the same status and reason: a quarantine that waits for the remediation, a drain that waits for
  a `PodDisruptionBudget`, or the error of a pass.
- The requests of the steps of a remediation ladder. `Remediated` stays `InProgress`, and the stage does not write the
  steps of a ladder that runs.
- Each action of the incident controller, such as an escalation copy or the delete at the TTL. The incident
  controller writes no condition of the `Incident`.

Each controller also writes a `Warning` Event for each failed pass:

| Reason | Controller |
| --- | --- |
| `QuarantinePassFailed` | Quarantine |
| `DrainerPassFailed` | Drain |
| `LogCollectorPassFailed` | Log collection |
| `RemediationPassFailed` | Remediation |
| `IncidentPassFailed` | Incident controller |

Each controller writes at most 5 `Warning` Events a second: failed passes and changes to `Failed`. By default, a stage
also writes at most 5 `Normal` Events a second. A controller drops the other Events. Each limit has its own token
bucket, so the `Normal` Events never take the budget of the failures. The value `normalEventQPS` of each stage sets its
limit. See [Events](configuration/controller-manager.md#events).

At scale, the Events are a sample. In the model of 100,000 nodes, 30 new `Incident`s arrive each second. Then each
stage makes about 60 condition changes a second. Its limit of 5 writes about one `Normal` Event in twelve. The
kube-apiserver keeps an Event for one hour by default. At their limits, the four stages keep at most 72,000 `Normal`
Events, about 74 MB at 1.03 KB each. The `Warning` Events of the five controllers add at most 90,000. The status of the
`Incident`, the metrics, the logs and the traces stay the full record.

### Read the Incident

The `Incident` of a node holds its failures and the progress of each stage. Its conditions tell what each stage did:

```shell
kubectl get incident <node> -o jsonpath='{range .status.conditions[*]}{.type}={.reason}: {.message}{"\n"}{end}'
```

See [Incident Data Model](incident-data-model.md).

## 3. Can I Use My Own Repair? Write a Remediation Plugin

**The pipeline asks for each repair in a `RemediationRequest`.**

After the drain and the log collection, the remediation stage creates a `RemediationRequest`. It asks for the first
recovery step of the failed entity. Your plugin watches the requests, does the action, and sets the conditions
`Accepted` and `Succeeded`. You keep full control of the repair: a cloud API, a BMC, or a data center system.

See [Write a Remediation Plugin](remediation-plugin.md).

## 4. How Do I Change the Drain? Configure the Pod Policies

**Each pod policy gives a drain mode to the pods that it selects.**

| Mode | Behavior |
| --- | --- |
| `Evict` | Evicts the pods with the Eviction API. |
| `DeleteAfterTimeout` | Waits for the pods to exit, and deletes the pods that are left at the timeout. |
| `WaitForCompletion` | Waits with no time limit for the pods to exit. |
| `External` | Gives the pods to a drain plugin in a `DrainRequest`. |
| `Skip` | Leaves the pods on the node. |

```yaml
drain:
  enabled: true
  policies:
  - namespaces: ["database"]
    mode: WaitForCompletion
  - namespaces: ["batch-*"]
    mode: DeleteAfterTimeout
    timeout: 1h
  - namespaces: ["frontend"]
    mode: Evict
```

The first pod policy that selects a pod gives its mode. A pod that no policy selects stays on the node. See
[Drain](drainer.md) and [Write a Drain Plugin](drain-plugin.md).

## 5. Do the Pods Need Checks Before They Start? Turn on Preflight

A `Preflight` rule of a `LifecyclePolicy` adds checks to the pods with a device that it matches. The checks run as init
containers before the containers of the pod. See [Preflight](preflight.md).

## 6. How Do I Report a Failure? Write an Agent

An agent reports the health of the entities of its node to the incident gRPC API. See [Write an Agent](agents.md).

## Node Status Examples

### A Node with a Failure of a GPU

The node has the state label and the condition with both flags of the incident controller on.

```yaml
apiVersion: v1
kind: Node
metadata:
  name: gpu-node-01
  labels:
    accelerator-health.node.x-k8s.io/state: draining
spec:
  unschedulable: true
  taints:
  - key: example.com/accelerator-failed
    value: "true"
    effect: NoSchedule
status:
  conditions:
  - type: DeviceFailed
    status: "True"
    reason: FailureOpen
    message: "gpu GPU-0: GpuXidError (recovery: COMPONENT_RESET)"
```

### A Node after its Repair

After the release, the incident controller deletes the `Incident`. With a flag on, it then removes the Node conditions
and the state label of the `Incident`, and last its finalizer. Thus a repaired node has no condition and no label of the
pipeline.

## Responsibilities

| Part | Responsibility | What it sets |
| --- | --- | --- |
| apiserver | Checks the reports, and writes the failures. | The `Incident` of the node. |
| Quarantine stage | Keeps new work off the node. | The cordon, the taints and the labels. |
| Drain stage | Moves the workloads. | Evictions, deletions and `DrainRequest`s. |
| Log collection stage | Collects the logs. | A log collector pod. |
| Remediation stage | Asks for the repair, and tests the node. | `RemediationRequest`s and `ValidationRequest`s. |
| Incident controller | Ends the `Incident`s, and with its flags shows the failures on the node. | The deletes of the `Incident`s, and with its flags the Node conditions and the state label. |

## API Stability

The API is `v1alpha1`, and the pipeline is a prototype. Each part of this API can change.
