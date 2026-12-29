# Drain Configuration

## Overview

The drain stage moves the workloads off a quarantined node. This document describes the drain section of a rule, the
device kinds, and the flags of the drainer controller. See [Drain](../drainer.md) for how the stage
works.

## The Drain Section

```yaml
drain:
  enabled: true
  policies:
  - namespaces: ["inference-*"]
    mode: Evict
  - namespaces: ["training-*"]
    ownerKinds: ["Job"]
    podSelector:
      matchLabels:
        example.com/checkpoint: "true"
    mode: DeleteAfterTimeout
    timeout: 30m
  - namespaces: ["slurm"]
    mode: External
  - mode: WaitForCompletion
```

| Field | Description |
| --- | --- |
| `enabled` | `true`: drain the node. `false`: stop the pipeline at the drain. |
| `policies` | The pod policies, in order: 1 to 32. An enabled section needs them, and a disabled section takes none. |

## Pod Policies

A pod policy selects the pods that match all of its selectors. The first pod policy that selects a pod gives its mode.
The drain ignores a pod that no pod policy selects.

| Field | Description |
| --- | --- |
| `namespaces` | Glob patterns of the namespaces of the pods: up to 32. `*` is any text, and `?` is one character. No list selects each namespace. |
| `podSelector` | A label selector of the pods. |
| `ownerKinds` | The kinds of the controller of the pod in its owner reference, such as `StatefulSet` or `Job`: up to 16. |
| `mode` | The mode of the pods: `Evict`, `DeleteAfterTimeout`, `WaitForCompletion`, `External` or `Skip`. |
| `timeout` | The time from the first step of the drain until the drain deletes the pods that are left. Only with `DeleteAfterTimeout`, and at least `1m`. |
| `onlyPodRequestingDevices` | In a drain of the whole node: move only the pods of the policy that use a device of a device kind. |

The mode `EvictionRequest` is in the API, but the drainer does not support it yet. A section with it stops the start of
the controller-manager. `onlyPodRequestingDevices` needs at least one device kind.

### The Order of the Steps

The drain moves the pods of one mode at a time:

1. `Evict`: the pods with the Eviction API.
2. `DeleteAfterTimeout`: the pods of the shortest timeout first.
3. `WaitForCompletion`: the pods that must end by themselves.

The pods of `External` go to a drain plugin at once, and the drain waits for the plugin. The pods of `Skip` stay.

## Device Kinds

A partial drain finds the pods of a failed device from the device annotation of each pod. The device kinds of the
`DeviceConfiguration` tell the drain how a pod gets a device of each kind. The chart value `nodeAgent.deviceKinds` sets
them for the node-agent and the drainer:

```yaml
nodeAgent:
  deviceKinds:
    gpu:
      devices:
      - driver: gpu.example.com
        deviceClasses: ["gpu.example.com"]
        entityValueAttribute: uuid
```

The device kind is the component kind of the incidents, such as `gpu`. When an agent reports another kind, a partial
drain of its device fails. See [Node-agent Configuration](node-agent.md#device-kinds).

### Partial Drain Errors

| Message | What to do |
| --- | --- |
| `the node-agent records no device of the kind <kind>` | Add the kind to `nodeAgent.deviceKinds`, or use a kind of the configuration in the agent. |
| `pod <name> is requesting devices but is missing device annotation` | Wait for the node-agent. Check that the node-agent runs on the node. |
| `pod <name> is requesting <resource> but its device annotation has no entry for it` | Wait for the node-agent. A DRA device needs its value in a `ResourceSlice`. |
| `resource <name> is served by DRA driver <driver>, which the device kind does not list` | Add the driver to `nodeAgent.deviceKinds`. |
| `ResourceClaim <name> is not allocated yet` | Wait. The drain tries again. |

The first error stops the drain with `Drained` `Failed`. The other errors make the drain wait and try again.

## Flags

| Flag | Chart value | Default | Description |
| --- | --- | --- | --- |
| `--device-config` | `nodeAgent.deviceKinds` | | The YAML file of the `DeviceConfiguration`. With no file, there is no device kind. |
| `--drain-request-namespace` | The namespace of the release | The namespace of the pod | The namespace of the `DrainRequest`s. |
| `--drainer-qps` | `controllerManager.drainer.qps` | `500` | The QPS of the client of the controller. |
| `--drainer-burst` | `controllerManager.drainer.burst` | `1000` | The burst of the client of the controller. |
| `--drainer-concurrent-reconciles` | `controllerManager.drainer.concurrentReconciles` | `16` | The passes that run at the same time. The chart sets `64`. |
| `--drainer-normal-event-qps` | `controllerManager.drainer.normalEventQPS` | `5` | The most `Normal` Events that the controller writes each second. `0` writes none. See [Read the Events of a Stage](../INTEGRATIONS.md#read-the-events-of-a-stage). |
| `--drainer-eviction-timeout` | `controllerManager.drainer.evictionTimeout` | `60s` | The grace period of an eviction, and the time after it until the drainer force-deletes the pod. |
| `--drainer-not-ready-timeout` | `controllerManager.drainer.notReadyTimeout` | `5m` | The time after which a drain of the whole node ignores a pod that is not ready. |

The start of the controller-manager stops when a timeout is not positive. Each eviction uses the eviction timeout as
the grace period, also when the pod spec has a longer one. Set a longer eviction timeout for workloads that need more
time to stop.

## Metrics

| Metric | Description |
| --- | --- |
| `accelerator_health_drainer_pod_evictions_total` | The eviction requests, by result. |
| `accelerator_health_drainer_pod_force_deletions_total` | The pods that the drain deleted with force, by the namespace of the pod. |
| `accelerator_health_drainer_force_delete_timeouts_total` | The drain passes that reached the timeout of `DeleteAfterTimeout`. |
| `accelerator_health_incident_drain_start_time_seconds` | The start of the drain of each node that runs. |

See [Metrics](../METRICS.md#drain).
