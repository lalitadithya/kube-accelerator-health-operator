# Drain

## Overview

The drain stage moves the workloads off a quarantined node. It follows the drain section of the `PipelinePolicy`: a
list of pod policies, each with a mode. A mode says how the pods of the policy leave the node.

### Why Do You Need This?

The quarantine keeps new pods off the node. But the pods on the node continue to run on the failed hardware:

- **Wrong results**: a pod on a bad device can give wrong results.
- **Blocked repair**: a reboot or a reset of a device needs the pods of the device to stop first.
- **Different workloads**: a web server can move at once, but a training job needs time for a checkpoint.

## How It Works

The drain controller acts on an `Incident` with `Quarantined` `True` at its generation. It skips a deleted or a paused
`Incident`. For a new generation, it makes a plan:

1. It selects the open entry of the highest type, as the quarantine stage does.
2. It finds the top rule of the `PipelinePolicy`s with a drain section that matches this entry and the `Node`.
3. For a node entry, the plan drains the whole node. For a device entry, the plan drains only the pods of the devices
   of the entry: a partial drain.
4. With no open entry, the plan is empty. After an older plan, `Drained` gets the reason `Stopped`.
5. With no rule, or with `enabled: false`, the stage does not write, and the later stages do not start.

Then, on each pass, the controller runs the next step of the plan:

1. It lists the pods of the node. Each pod gets the mode of the first pod policy that selects it.
2. It moves the pods of one mode at a time: `Evict`, then `DeleteAfterTimeout` with the shortest timeout first, then
   `WaitForCompletion`.
3. It gives the pods of the mode `External` to a drain plugin in a `DrainRequest`.
4. When no `Evict`, `DeleteAfterTimeout` or `WaitForCompletion` pod is left, and the `DrainRequest` is complete,
   `Drained` becomes `True`. For the `External` pods, the drain waits for the `DrainRequest`, not for the pods.

The drain ignores these pods:

- A pod that no pod policy selects, and a pod of the mode `Skip`. The drain does not wait for them.
- The pods of DaemonSets, the pods that ended, and the pods that an `Incident` owns, such as a log collector.
- In a drain of the whole node: a pod that stays after its grace period, and a pod that is not ready for 5 minutes.

No pass waits. A change of a pod or of a `DrainRequest`, or a time limit, starts the next pass.

### Drain Modes

| Mode | What the drain does | Use |
| --- | --- | --- |
| `Evict` | Evicts the pods with the Eviction API, which respects the PodDisruptionBudgets and the grace periods. | Workloads that can move at once. |
| `DeleteAfterTimeout` | Waits until the pods exit. Deletes the pods that are left at the timeout. | Jobs that need time for a checkpoint. |
| `WaitForCompletion` | Waits with no time limit until the pods exit. | Jobs that must end by themselves. |
| `External` | Gives the pods to a drain plugin in a `DrainRequest`, and waits for the plugin. | Workloads of a scheduler of their own, such as Slurm. |
| `Skip` | Leaves the pods on the node. The drain does not wait for them. | Pods that can stay on a failed node. |
| `EvictionRequest` | Not supported yet. A drain section with this mode stops the start. | |

The timeout of `DeleteAfterTimeout` counts from the creation of the `Incident`, and is at least `1m`. In a partial
drain, the drain force-deletes the `Evict` pods when one of them stays after its grace period.

> [!WARNING]
> With `WaitForCompletion`, a pod that does not exit by itself stays on the node. A StatefulSet pod is an example.
> Then the drain does not end, and the remediation does not start. The alert `AcceleratorHealthDrainTooLong` fires
> after two hours.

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
  policies:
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
only the pods that use the failed devices. The other pods of the node continue to run.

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

A partial drain keeps a pod that stays after its grace period, because the pod can still hold a device.

### External Drain

The drain gives the pods of the mode `External` to a drain plugin:

1. It creates a `DrainRequest` in the namespace of the release, with the node and the pods by namespace.
2. The `Incident` controls the `DrainRequest`, so the garbage collector deletes it with the `Incident`.
3. It waits for the condition `DrainComplete` of the `DrainRequest` to be `True`.
4. One `DrainRequest` of an `Incident` runs at a time.

See [Write a Drain Plugin](drain-plugin.md).

### Evictions and PodDisruptionBudgets

The mode `Evict` uses the Eviction API. A `PodDisruptionBudget` can refuse an eviction. Then the pass fails, and the
controller tries again with a backoff. The metric `accelerator_health_drainer_pod_evictions_total` counts the
evictions by result, also `pdb_blocked`.

Each eviction and each forced deletion has the UID and the `resourceVersion` of the pod as preconditions. Thus the
drain never deletes a new pod with the same name.

### No Undo

An eviction cannot be undone. When the plan changes, the drain runs the new plan. It does not move the pods of the old
plan back.

### Circuit Breakers

The drain checks the [circuit breakers](circuit-breaker.md) of the policy of its rule before each step. While a breaker
of the policy is `TRIPPED`, the drain moves no pod. A drain that runs, or a drain of a changed `Incident`, waits:
`Drained` becomes `False` with the reason `InProgress` and the message `Waiting for a circuit breaker`. A drain that
ended keeps its condition. The drain goes on after the reset of the breaker and a restart. The `Incident` keeps the
policy of the drain in `status.drain.policy`.

## Known Limits

- The mode `EvictionRequest` stops the start of the controller-manager.
- The drain never moves a pod with the label `pod-template-generation`. Kubernetes sets it on each DaemonSet pod.
