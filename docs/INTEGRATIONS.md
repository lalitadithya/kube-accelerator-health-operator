# Integrations

The pipeline shows the failures of the nodes through standard Kubernetes objects, and takes plugins at its edges. This
document shows how your schedulers, monitors and repair systems work with it.

## Integration Model

The integration has six parts:

1. **Is a node bad?** Check the [cordon, the taints and the labels](#1-is-a-node-bad-check-the-quarantine).
   - The quarantine stage cordons, taints or labels a failed node, as the `PipelinePolicy` says.
   - Use these marks for the decisions of a scheduler and of your automation.
2. **Why is a node bad?** Check the [Incident](#2-why-is-a-node-bad-check-the-incident).
   - The `Incident` of the node holds each failure, such as `NodeFailed`, and the progress of each stage.
   - The gauges of the incident controller show the unresolved failures and the state of each node. Use them for
     monitors, alerts and dashboards.
3. **Can I use my own repair?** Write a [remediation plugin](#3-can-i-use-my-own-repair-write-a-remediation-plugin).
   - The remediation stage asks for each recovery action in a `RemediationRequest`.
4. **How do I change the drain?** Configure the [pod policies](#4-how-do-i-change-the-drain-configure-the-pod-policies).
   - Each pod policy gives a mode to the pods that it selects.
5. **Do the pods need checks before they start?** Turn on
   [Preflight](#5-do-the-pods-need-checks-before-they-start-turn-on-preflight).
6. **How do I report a failure?** Write an [agent](#6-how-do-i-report-a-failure-write-an-agent).

## Quick Start

**For decisions of a scheduler:**

```shell
kubectl get nodes --field-selector spec.unschedulable=true
kubectl get incidents
```

**For monitors:**

```promql
# The nodes with an unresolved failure
accelerator_health_incident_entry_unresolved == 1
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
7. **Unquarantine**: the quarantine stage unquarantines the node after its tests pass.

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
| Cordon | `quarantine.cordon: {enabled: true}` | The scheduler sends no new pod to the node. |
| Taint | `quarantine.taint` | A pod with a toleration can still run on the node. The effect is `NoSchedule` or `PreferNoSchedule`. |
| Label | `quarantine.label` | Your tools select the quarantined nodes by label. |

Someone else can also cordon a node. To know that the pipeline quarantined a node, read its `Incident`. The column
`Quarantined` of `kubectl get incidents` shows the reason of the condition, such as `Succeeded`.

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

```promql
# The nodes whose remediation failed
accelerator_health_incident_state{state="remediation-failed"} == 1

# The number of the nodes in each state
sum by (state) (accelerator_health_incident_state)
```

## 2. Why Is a Node Bad? Check the Incident

**Use the gauges of the incident controller for monitors, alerts and dashboards.**

The marks of the quarantine tell you that a node is bad. The `Incident` of the node tells you why. Each entry of the
`Incident` has a type:

| Entry type | Description |
| --- | --- |
| `NodeFailed` | A failure of the node, or of a device whose first recovery step acts on the node. |
| `NodeDegraded` | A degradation of the node, or of a device whose first recovery step acts on the node. |
| `DeviceFailed` | A failure of a device, such as a GPU. |
| `DeviceDegraded` | A degradation of a device. |

`kubectl get incidents` shows the reason of the condition of each stage. The columns are the same in each storage mode:

```text
NAME          PAUSED   QUARANTINED   DRAINED      LOGCOLLECTED   REMEDIATED   AGE
gpu-node-01            Succeeded     InProgress                               2m
```

### Monitor with Prometheus

At the end of each reconcile, the incident controller sets two gauges of the node from its `Incident`. They need no
kube-state-metrics:

- `accelerator_health_incident_entry_unresolved` has the labels `node`, `type` and `reason`. It is 1 for each entry type
  and impact reason with an unresolved impact.
- `accelerator_health_incident_state` has the labels `node` and `state`. It is 1 for the state of the pipeline on the
  node, while the quarantine holds.

```promql
# The nodes with an unresolved failure
accelerator_health_incident_entry_unresolved == 1

# The count of the nodes with an unresolved failure or degradation
count(count by (node) (accelerator_health_incident_entry_unresolved == 1))
```

```yaml
- alert: AcceleratorNodeFailed
  expr: accelerator_health_incident_entry_unresolved{type="NodeFailed"} == 1
  for: 5m
  labels:
    severity: critical
  annotations:
    summary: "Node {{ $labels.node }} has an unresolved failure"
```

See [Gauges of the Node](incident-controller.md#gauges-of-the-node) for each state. For the other metrics of the
pipeline, see [Metrics](METRICS.md).

### Read the Events of a Stage

Each controller writes Events on the object of its reconcile. The Events of an `Incident` are in the namespace
`default`:

```shell
kubectl describe incident <node>
kubectl get events -n default --field-selector involvedObject.kind=Incident
```

A controller writes an Event when its reconcile gives a condition a new status or reason. These conditions are the
conditions of the stages on an `Incident`, and `Validated` on a `ValidationRequest`. A change to the reason `Failed`
gives a `Warning` Event, so that `type=Warning` selects each failure. Each other change gives a `Normal` Event. The
message of the Event is the message of the condition. When the condition names a changed object, such as a log pod,
the Event names it too:

| Condition | Status and reason | Event type | Event reason |
| --- | --- | --- | --- |
| `Quarantined` | `False`, `InProgress` | `Normal` | `QuarantineInProgress` |
| `Quarantined` | `True`, `Succeeded` | `Normal` | `Quarantined` |
| `Quarantined` | `False`, `Unquarantined` | `Normal` | `Unquarantined` |
| `Drained` | `False`, `InProgress` | `Normal` | `DrainInProgress` |
| `Drained` | `True`, `Succeeded` | `Normal` | `Drained` |
| `Drained` | `False`, `Failed` | `Warning` | `DrainFailed` |
| `LogCollected` | `False`, `InProgress` | `Normal` | `LogCollectionInProgress` |
| `LogCollected` | `True`, `Succeeded` | `Normal` | `LogCollected` |
| `Remediated` | `False`, `Started` | `Normal` | `RemediationStarted` |
| `Remediated` | `False`, `InProgress` | `Normal` | `RemediationInProgress` |
| `Remediated` | `True`, `Succeeded` | `Normal` | `Remediated` |
| `Remediated` | `False`, `Failed` | `Warning` | `RemediationFailed` |
| `Validated` | `False`, `InProgress` | `Normal` | `ValidationInProgress` |
| `Validated` | `True`, `Succeeded` | `Normal` | `Validated` |
| `Validated` | `False`, `Failed` | `Warning` | `ValidationFailed` |

These actions change no status and no reason, so they write no Event of a change:

- A new message with the same status and reason: a quarantine that waits for the remediation, a drain that waits for
  a `PodDisruptionBudget`, or the error of a reconcile.
- The requests of the steps of a remediation ladder. `Remediated` stays `InProgress`, and the stage does not write the
  steps of a ladder that runs.
- Each action of the incident controller, such as an escalation copy or the delete at the TTL. The incident
  controller writes no condition of the `Incident`.

Each controller also writes a `Warning` Event for each failed reconcile, on the object of the reconcile:

| Reason | Controller | Object |
| --- | --- | --- |
| `QuarantineReconcileFailed` | `quarantine` | The `Incident` |
| `DrainerReconcileFailed` | `drainer` | The `Incident` |
| `LogCollectorReconcileFailed` | `logcollector` | The `Incident` |
| `RemediationReconcileFailed` | `remediation` | The `Incident` |
| `IncidentReconcileFailed` | `incident` | The `Incident` |
| `ValidationReconcileFailed` | `validation` | The `ValidationRequest` |
| `NewNodeReconcileFailed` | `newnode` | The `Node` |
| `NewNodeGateReconcileFailed` | `newnodegate` | The `Node` |
| `PreflightReconcileFailed` | `preflight` | The gang ConfigMap |
| `IncidentReportReconcileFailed` | `incidentreport` | The `IncidentReport` |

An `Incident`, a `Node`, a `ValidationRequest` and an `IncidentReport` have no namespace, so their Events are in the
namespace `default`. The Events of a gang ConfigMap are in the namespace of the ConfigMap.

Each controller writes at most 5 `Warning` Events a second: failed reconciles and changes to `Failed`. It also writes
at most 5 `Normal` Events a second. A controller drops the other Events. Each limit has its own token bucket, so the
`Normal` Events never take the budget of the failures. No flag changes these limits. See
[Events](configuration/controller-manager.md#events).

At scale, the Events are a sample. In the model of 100,000 nodes, 30 new `Incident`s arrive each second. Then each
stage makes about 60 condition changes a second. Its limit of 5 writes about one `Normal` Event in twelve.

The kube-apiserver keeps an Event for one hour by default. Only the four stages and the validation controller write
`Normal` Events. At their limits, they keep at most 90,000 of them, about 93 MB at 1.03 KB each. The `Warning` Events
of the ten controllers add at most 180,000. The status of the `Incident`, the metrics, the logs and the traces stay the
full record.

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
  podPolicies:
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

The quarantine stage cordoned and tainted the node. The `Node` shows no failure:

```yaml
apiVersion: v1
kind: Node
metadata:
  name: gpu-node-01
spec:
  unschedulable: true
  taints:
  - key: example.com/accelerator-failed
    value: "true"
    effect: NoSchedule
```

The `Incident` and the gauges of the incident controller show the failure and the state of the pipeline:

```text
$ kubectl get incidents
NAME          PAUSED   QUARANTINED   DRAINED      LOGCOLLECTED   REMEDIATED   AGE
gpu-node-01            Succeeded     InProgress                               2m

accelerator_health_incident_entry_unresolved{node="gpu-node-01",reason="GpuXidError",type="DeviceFailed"} 1
accelerator_health_incident_state{node="gpu-node-01",state="draining"} 1
```

### A Node after its Repair

After the unquarantine, the incident controller deletes the `Incident`, and then the gauges of the node. Thus a repaired
node has no unresolved failure and no state in the gauges.

## Responsibilities

| Part | Responsibility | What it sets |
| --- | --- | --- |
| apiserver | Checks the reports, and writes the failures. | The `Incident` of the node. |
| Quarantine stage | Keeps new work off the node. | The cordon, the taints and the labels. |
| Drain stage | Moves the workloads. | Evictions, deletions and `DrainRequest`s. |
| Log collection stage | Collects the logs. | A log collector pod. |
| Remediation stage | Asks for the repair, and tests the node. | `RemediationRequest`s and `ValidationRequest`s. |
| Incident controller | Ends the `Incident`s, and shows the failures and the state of each node. | The deletes of the `Incident`s, the resolves and the copies of the impacts, and the gauges of each node. |

## API Stability

The API is `v1alpha1`, and the pipeline is a prototype. Each part of this API can change.
