# Drain

## Overview

The drain stage moves the workloads off a quarantined node. It follows the drain policy of the `PipelinePolicy`: a
list of pod policies, each with a mode. A mode says how the pods of the policy leave the node.

### Why Do You Need This?

The quarantine keeps new pods off the node. But the pods on the node continue to run on the failed hardware:

- **Wrong results**: a pod on a bad device can give wrong results.
- **Blocked repair**: a reboot or a reset of a device needs the pods of the device to stop first.
- **Different workloads**: a web server can move at once, but a training job needs time for a checkpoint.

## How It Works

The drain controller acts on an `Incident` with `Quarantined` `True` at its generation. It skips a deleted or a paused
`Incident`. For a new generation, or with no stored plan, it makes a plan:

1. It selects the unresolved entry of the highest type, as the quarantine stage does.
2. It finds the top rule of the `PipelinePolicy`s with a drain policy that matches this entry and the `Node`.
3. For a node entry, the plan drains the whole node. For a device entry, the plan drains only the pods of the devices
   of the entry, also of the devices whose impacts resolved: a partial drain.
4. With no rule, or with `enabled: false`, the stage does not write, and the later stages do not start.
5. When the plan fails, the stage keeps its stored plan. `Drained` keeps its status, its reason and its generation,
   and shows the error. With no `Drained`, it becomes `False` with the reason `Failed`. For example, a drain rule can
   fail to evaluate. The next reconcile plans again.

Then, on each reconcile, the controller runs the next step of the plan:

1. It lists the pods of the node. Each pod gets the mode of the first pod policy that selects it.
2. It moves the pods of one mode at a time: `Evict`, then `DeleteAfterTimeout` with the shortest timeout first, then
   `WaitForCompletion`.
3. It gives the pods of the mode `External` to a drain plugin in a `DrainRequest`.
4. When no `Evict`, `DeleteAfterTimeout` or `WaitForCompletion` pod is left, and the `DrainRequest` is complete,
   `Drained` becomes `True`. For the `External` pods, the drain waits for the `DrainRequest`, not for the pods.

The drain ignores these pods:

- A pod that no pod policy selects, and a pod of the mode `Skip`. The drain does not wait for them.
- The pods of DaemonSets and the pods that ended.
- The pods of the pipeline. An `Incident` owns its log collector pods. The test pods of a `ValidationRequest` have the
  label `accelerator-health.node.x-k8s.io/validation-test`, in the namespace of the test objects: the namespace of the
  release. The drain moves a pod with this label in another namespace.
- In a drain of the whole node: a pod that stays after its deletion time. The API server sets the deletion time of a
  pod to the end of its grace period.
- In a drain of the whole node: a pod that is not ready for longer than the NotReady limit. The flag
  `--drainer-not-ready-timeout` sets this limit: 5 minutes by default.

No reconcile waits. A change of a pod or of a `DrainRequest`, or a time limit, starts the next reconcile. One reconcile
reads the clock once. When a step fails, the message of `Drained` shows the error, and the controller tries again with a
backoff. The message lists the errors in the order of the pods. A refusal of a `PodDisruptionBudget` is a wait, not a
failure: see [Evictions and PodDisruptionBudgets](#evictions-and-poddisruptionbudgets).

A change of a `Node` label that a drain rule reads also starts a reconcile. This reconcile is only for a quarantined
`Incident` of the node with no plan yet. Thus a node that gets the label of a drain rule later drains then.

### Drain Modes

| Mode | What the drain does | Use |
| --- | --- | --- |
| `Evict` | Evicts the pods with the Eviction API, which respects the PodDisruptionBudgets. The grace period of each pod is the eviction timeout. | Workloads that can move at once. |
| `DeleteAfterTimeout` | Waits until the pods exit, and does not stop them. At the timeout, force-deletes the pods that are left, with no grace period. | Jobs that end by themselves within the timeout. For a checkpoint at `SIGTERM`, use `Evict`. |
| `WaitForCompletion` | Waits with no time limit until the pods exit. | Jobs that must end by themselves. |
| `External` | Gives the pods to a drain plugin in a `DrainRequest`, and waits for the plugin. | Workloads of a scheduler of their own, such as Slurm. |
| `Skip` | Leaves the pods on the node. The drain does not wait for them. | Pods that can stay on a failed node. |
| `EvictionRequest` | Not supported yet. A drain policy with this mode stops the start. | |

The timeout of `DeleteAfterTimeout` counts from the first step of the drain, and is at least `1m`. The `Incident` keeps
the start in `status.drain.startedAt`, also across a restart. A new plan starts the timeout again, for example a drain
that widens to the whole node. A new impact or a repeated failure of the entry also gives a new plan. Thus a drain that
starts late, after a pause or after a circuit breaker, gives the pods the whole timeout.

While the drain waits for this timeout, the message of `Drained` names the pods to delete, at most 5. It also gives the
time of the delete.

`DeleteAfterTimeout` never starts the termination of a pod. At the timeout, it deletes the pods with the grace period
0, so a pod gets no time to save a checkpoint. For a job that saves a checkpoint when it gets `SIGTERM`, use `Evict`:
an eviction gives the pod the eviction timeout as its grace period.

Each eviction sends the eviction timeout as the grace period of the pod, as NVSentinel does. The flag
`--drainer-eviction-timeout` sets it: 60 seconds by default. Thus the grace period of the pod spec does not apply to
a drain.

In a partial drain, an `Evict` pod that stays longer than the eviction timeout after its deletion time is
overdue. The drain force-deletes only the overdue pods, and evicts the other `Evict` pods with the Eviction API. This
is a deliberate difference from the node-drainer of NVSentinel. When one pod is overdue, NVSentinel force-deletes all
the `Evict` pods of the node. Thus a pod that runs keeps the protection of its `PodDisruptionBudget`.

> [!WARNING]
> With `WaitForCompletion`, a pod that does not exit by itself stays on the node. A StatefulSet pod is an example.
> Then the drain does not end, and the remediation does not start. The gauge
> `accelerator_health_incident_drain_start_time_seconds` shows the start of such a drain.

> [!WARNING]
> A drain of the whole node ignores a pod that is not ready for longer than `--drainer-not-ready-timeout`, also with
> `WaitForCompletion`. Thus `Drained` can become `True` while such a pod runs, and a reboot can start before the pod
> exits. `Drained` `True` does not prove that each pod exited. For a pod that must stop cleanly, such as a database,
> check its shutdown directly before the repair.

### Pod Policies

A pod policy selects pods with all of its selectors. The first pod policy that selects a pod gives its mode:

| Field | Description |
| --- | --- |
| `namespaces` | Glob patterns of the namespaces, such as `training-*`. No list selects each namespace. |
| `podSelector` | A label selector of the pods. |
| `ownerKinds` | The kinds of the controller of the pod, such as `StatefulSet` or `Job`. |
| `mode` | The mode of the pods. |
| `timeout` | The timeout of `DeleteAfterTimeout`, and only of it. |
| `onlyPodRequestingDevices` | In a drain of the whole node: move only the pods of the policy that use a device of a device kind. |

```yaml
drain:
  enabled: true
  podPolicies:
  - namespaces: ["inference-*"]
    mode: Evict
  - namespaces: ["training-*"]
    ownerKinds: ["Job"]
    mode: DeleteAfterTimeout
    timeout: 30m
  - namespaces: ["slurm"]
    mode: External
  - mode: WaitForCompletion
```

Put the most specific policy first. A pod policy with no selector at the end selects all the other pods.

## Configuration

See [Drain Configuration](configuration/drainer.md) for each field and flag.

## Key Features

### Partial Drain

When a device fails and its first recovery step acts on the device, the entry is a device entry. Then the drain moves
only the pods that use the devices of the selected entry. The other pods of the node continue to run.

The devices are each device of an impact of the entry, also a device whose impact resolved. The remediation has the same
scope. Thus a pod that uses only a GPU with resolved impacts moves when another GPU keeps the entry unresolved. The plan
lists the devices in `.status.drain.plan.devices` of the `Incident`.

The drain finds the pods of a device from the annotation `accelerator-health.node.x-k8s.io/devices`, which the
[node-agent](node-agent.md) writes. The device kinds of the `DeviceConfiguration` tell the drain which resources and
DRA drivers give a device of each kind.

A partial drain waits in these cases, and tries again:

| Case | What to do |
| --- | --- |
| A pod requests a device of the kind, and has no device annotation yet. | Wait for the node-agent. Check that the node-agent runs on the node. |
| The annotation of a pod has no entry for a resource or a driver that the pod requests. | Wait for the node-agent. A DRA device needs its value in a `ResourceSlice`. |
| A DRA driver serves a resource of the kind, but the device kind does not list the driver. | Add the driver to `nodeAgent.deviceKinds`. |
| A `ResourceClaim` of the pod is not in the cache, or is not allocated yet. | Wait. The drain tries again. |

When the device kind of an impact is not in the `DeviceConfiguration`, the drain cannot run. `Drained` becomes
`False` with the reason `Failed`. Add the kind to `nodeAgent.deviceKinds`, or use a component kind of the
configuration in the agent.

A partial drain keeps a pod that stays after its deletion time, because the pod can still hold a device. After the
eviction timeout, the drain force-deletes such a pod of the mode `Evict`.

### External Drain

The drain gives the pods of the mode `External` to a drain plugin:

1. It creates the `DrainRequest` `drain-<node>` in the namespace of the release, with the node and the pods by
   namespace. A node has one `DrainRequest`, which each plan of the drain uses in turn.
2. The `Incident` controls the `DrainRequest`, so the garbage collector deletes it with the `Incident`.
3. It waits for the condition `DrainComplete` of the `DrainRequest` to be `True`.
4. A `DrainRequest` of an older plan holds the drain until it is complete. This applies also when no pod of the mode
   `External` is left. When the new plan has such pods, the stage then deletes the old request. It creates the request
   of the new plan with the same name.

See [Write a Drain Plugin](drain-plugin.md).

### Evictions and PodDisruptionBudgets

The mode `Evict` uses the Eviction API. A `PodDisruptionBudget` can refuse an eviction. Then the drain waits for the
budget:

- `Drained` stays `False` with the reason `InProgress`, and its message names each refused eviction.
- The other evictions of the reconcile go on.
- The reconcile runs again after at most 5 seconds, as `kubectl drain` does, or at an earlier time limit of the drain.

Another failure of an eviction, also next to a refusal, fails the reconcile. Then the controller tries again with a
backoff. The metric `accelerator_health_drainer_pod_evictions_total` counts the evictions by result: `pdb_blocked` for a
refusal of a `PodDisruptionBudget`, and `throttled` for another `429`, such as the flow control of the kube-apiserver.

Each eviction and each forced deletion has the UID and the `resourceVersion` of the pod as preconditions. Thus the
drain never deletes a new pod with the same name.

### No Undo

An eviction cannot be undone. When the plan changes, the drain runs the new plan. It does not move the pods of the old
plan back.

### Circuit Breakers

The drain checks the [circuit breaker](circuit-breaker.md) of its rule before each step. While that breaker is
`TRIPPED`, the reconcile stops with one log line: the drain moves no pod and does not write, so `Drained` stays as it
is. The drain goes on after the reset of the breaker and a restart. The `Incident` keeps the rule of the drain in
`status.drain.rule`.

## Known Limits

- The mode `EvictionRequest` stops the start of the controller-manager.
- The drain never moves a pod with the label `pod-template-generation`. Kubernetes sets it on each DaemonSet pod.
