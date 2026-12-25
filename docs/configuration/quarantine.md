# Quarantine Configuration

## Overview

The quarantine stage keeps new workloads off a failed node. This document describes the quarantine section of a rule,
the circuit breakers, and the flags of the quarantine controller. See [Quarantine](../quarantine.md)
for how the stage works.

## The Quarantine Section

```yaml
quarantine:
  enabled: true
  cordon: {}
  taint:
    key: example.com/accelerator-failed
    value: "true"
    effect: NoSchedule
  label:
    key: example.com/quarantined
    value: "true"
```

| Field | Description |
| --- | --- |
| `enabled` | `true`: quarantine the node. `false`: keep the node out of quarantine, and stop the later stages. |
| `cordon` | Mark the node unschedulable. It is an empty object: `cordon: {}`. |
| `taint` | The taint of the quarantine, with a `key`, a `value` and an `effect`. The effect is `NoSchedule` or `PreferNoSchedule`. |
| `label` | The label of the quarantine, with a `key` and a `value`. |

An enabled section sets at least one of `cordon`, `taint` and `label`. A disabled section sets none of them. A taint
takes no `timeAdded`.

### Add or Change a Rule

1. Write the rule in a `PipelinePolicy`.
2. Apply the policy.
3. Restart the apiserver and the controller-manager, which read the policies at their start.
4. Check the logs of the start for an error of the rule.

```bash
kubectl apply -f pipelinepolicy.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
kubectl -n kube-accelerator-health-operator logs deployment/controller-manager | grep -i policies
```

A change of a rule acts on the next new generation of each `Incident`. A quarantine that a node has stays until the
release.

### Cordon or Taint

The release lifts the cordon, the taint and the label of the quarantine, also when the node had them before. Choose the
marks for your operations:

| Marks | Use |
| --- | --- |
| Cordon only | No operator cordons the nodes for other reasons. |
| Taint only | Your operators cordon nodes for maintenance. The release then keeps their cordon. |
| Taint and label | Your scheduler or your tools select the nodes by a taint or a label. |

A node can have a taint with the key and the effect of the quarantine, and another value. Then the stage adds no taint.

## Circuit Breakers

```yaml
spec:
  circuitBreakers:
  - name: fleet
    window: 5m
    maxQuarantinedInWindow: 10%
    maxQuarantined: 20%
```

| Field | Default | Description |
| --- | --- | --- |
| `name` | | The name of the breaker in the ConfigMap of its policy, the logs and the metrics: at most 63 lowercase letters, digits and dashes. |
| `window` | `5m` | The window of `maxQuarantinedInWindow`: from `1s` to `10m`. |
| `maxQuarantinedInWindow` | | The limit of the cordons in the window: a number from 1, or a percentage from `1%` to `100%`. |
| `maxQuarantined` | | The limit of the nodes in quarantine at the same time, in the same form. |
| `match` | | The Node rules of the nodes of the pool of the breaker, with `all` or `any`. The bounds count only these nodes. With no `match`, the pool has all the nodes. |

A breaker needs at least one of `maxQuarantinedInWindow` and `maxQuarantined`. A policy has at most 8 breakers. The
ConfigMap of the policy keeps the state of each breaker. The ConfigMap has the name of the policy, in the namespace of
the release. See [Circuit Breakers](../circuit-breaker.md).

## Flags

| Flag | Chart value | Default | Description |
| --- | --- | --- | --- |
| `--quarantine-qps` | `controllerManager.quarantine.qps` | `300` | The QPS of the client of the controller. |
| `--quarantine-burst` | `controllerManager.quarantine.burst` | `600` | The burst of the client of the controller. |
| `--quarantine-concurrent-reconciles` | `controllerManager.quarantine.concurrentReconciles` | `4` | The passes that run at the same time. |

The circuit breakers admit the new quarantines one at a time, so the passes are safe at the same time. Near a limit of
a breaker, the order of the passes decides which nodes it admits. The order of the reports does not.

## Metrics

| Metric | Description |
| --- | --- |
| `accelerator_health_quarantine_part_changes_total` | The parts of a quarantine that a `Node` patch added or lifted, by part and direction. |
| `accelerator_health_quarantine_repairs_total` | The passes that applied a quarantine again after someone removed a part of it. |
| `accelerator_health_quarantine_breaker_state` | The state of each breaker. |

See [Metrics](../METRICS.md#quarantine).
