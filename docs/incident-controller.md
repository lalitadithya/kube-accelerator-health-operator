# Incident Controller

## Overview

The incident controller ends the `Incident`s. It does these jobs:

- It deletes the `Incident`s with no impact one minute after their creation, and the `Incident`s that a TTL rule
  matches.
- It resolves the impacts with validation tests after the remediation and its tests succeed.
- It copies the impacts of an escalation into the node entry.

Two flags, off by default, add writes to the `Node`s:

- `--incident-node-conditions` writes a Node condition for each entry type of the `Incident`, such as `NodeFailed`.
- `--incident-node-state-label` writes the state of the pipeline on the node in the label
  `accelerator-health.node.x-k8s.io/state`.

### Why Do You Need This?

- **Visible failures**: with the flags, dashboards and schedulers read Node conditions and labels, not `Incident`s.
- **One record for each failure**: an `Incident` goes after its node returns to service, so the next failure starts
  clean.
- **Tests that end a failure**: an agent that cannot judge the health of an entity names a test. The incident
  controller resolves the impact after the remediation and its tests succeed.

## How It Works

Each pass does the first case that applies to one `Incident`. Its one write starts the next pass, so the cases run in
order:

1. The `Incident` has a deletion timestamp: remove its Node conditions, then its state label, then its finalizer.
2. The `Incident` has no impact one minute after its creation, or a TTL rule matches: delete the `Incident`.
3. `Remediated` is `True`: resolve the open impacts with validation tests.
4. A copy differs from its `Escalation` requests: apply the copies.
5. With `--incident-node-conditions`, the Node conditions of the entry types differ: apply the finalizer, then the
   conditions.
6. With `--incident-node-state-label`, the state label of the `Node` differs: apply or remove it.

A pause with `spec.responsePaused: true` stops case 3 and the TTL rule of no activity.

With both flags off, the controller adds no finalizer, and it reads and writes no `Node`. Case 1 then has nothing to
remove.

### Node Conditions

With the flag `--incident-node-conditions`, the chart value `controllerManager.incident.nodeConditions`, the
controller writes one Node condition for each entry with impacts. The type of the condition is the entry type:

| Condition | Status | Reason | Message |
| --- | --- | --- | --- |
| `DeviceFailed` | `True` | `FailureOpen` | The open impacts, such as `gpu GPU-0: GpuXidError (recovery: COMPONENT_RESET)`. |
| `NodeFailed` | `True` | `FailureOpen` | The open impacts, such as `Node gpu-node-17: DeviceFellOffBus (recovery: REBOOT)`. |
| Each type | `False` | `FailureResolved` | `Resolved`: the agents resolved each impact of the type. |

The message lists each open impact as `<kind> <match>: <reason>`, and the first action of its ladder. A message has at
most 1,024 bytes. It ends with `<n> more in the Incident` when it leaves out impacts. The types are `DeviceFailed`,
`DeviceDegraded`, `NodeFailed`, `NodeDegraded`, `NodeGroupFailed` and `NodeGroupDegraded`.

With a flag on, the controller adds its finalizer `accelerator-health.node.x-k8s.io/node-conditions` to the `Incident`
after the first impact. It keeps the finalizer while the `Node` has its conditions or its label. At the delete of the
`Incident`, it removes them first. The incident service creates an `Incident` with no impact, and then applies the
first report. Thus a finalizer before the first impact can make the first report fail.

### State Label

With the flag `--incident-node-state-label`, the chart value `controllerManager.incident.nodeStateLabel`, the label
`accelerator-health.node.x-k8s.io/state` shows the state of the pipeline on the node. It comes from the stage conditions
at the generation of `Quarantined`, the latest stage first:

| Value | Description |
| --- | --- |
| `quarantined` | The quarantine stage quarantined the node. No later stage started, or the drain stopped. |
| `draining` | The drain moves the pods. |
| `drain-succeeded` | The drain ended. The pod of the log collection can run. |
| `drain-failed` | The drain cannot run. |
| `log-collecting` | The log collection tries again after an error, or waits for a circuit breaker. |
| `log-collection-succeeded` | The log collection ended. |
| `remediating` | The remediation or its validation runs. |
| `remediation-succeeded` | The remediation succeeded, and its tests passed, if it had tests. |
| `remediation-failed` | The remediation failed. |

A node with no quarantine has no label. The label follows the conditions, with no checks of the transitions.
Rarely, it shows an earlier stage while the remediation ends older steps.

```bash
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
```

### TTL Rules

The controller deletes an `Incident` in these cases:

| Rule | When |
| --- | --- |
| No impact | No entry has an impact one minute after the creation of the `Incident`, also with a pause. The incident service creates such an `Incident` before the first apply of a call. The call writes its first impact well within that minute. A call that ends first leaves it. |
| Release | Each impact has `resolved: true`, and the quarantine stage released the node: `Quarantined` has the reason `Unquarantined`. |
| No activity | No stage condition changed for the TTL, 14 days by default. A paused `Incident` does not expire. |

Each delete has the UID and the `resourceVersion` of the `Incident` that the pass read. Thus it never deletes an
`Incident` that a call changed after the read. A pass of a younger empty `Incident` waits until the end of its minute.

The garbage collector also deletes the `Incident` of a deleted or a replaced node, because the `Node` owns it. The
delete of an `Incident` deletes its requests and its log collector pods. It does not lift the quarantine of its node.

The metric `accelerator_health_ttl_incident_deletions_total` counts the deletes of these rules.

### Resolve with Tests

An impact with validation tests has no `RESOLVED` from its agent. When `Remediated` becomes `True`, the controller
resolves each open impact with tests of the selected entry. After an escalation, it also resolves the sources of an open
copy with tests. A copy then resolves with its sources.

### Escalation Copies

The remediation of a device can record an `Escalation` request. Then the controller copies the open impact into the
node entry of the same severity:

- The copy has the entity and the reason of its source, and the agent of the incident controller.
- The copy has the steps of the ladder that do not act on a device.
- The copy is open while one of its sources is open. Only a request with the current reopen count of its source counts.
  A request of an earlier failure leaves the copy resolved. Thus a repeated failure first gets the steps of its device.
- The reopen count of the copy is the sum of the counts of its sources. A new escalation of a repeated failure gives
  the copy this count and the tests of the source. The apiserver lets the incident controller change these fields only
  then.

The incident controller finds its own agent at its start, with a `SelfSubjectReview`. To copy impacts, it must run as a
service account.

### The Other Writer of the Spec

The apiserver writes the impacts of an `Incident`, and a user writes only `spec.responsePaused`. The incident controller
is the one other writer of the spec. The apiserver must know its service account in each storage mode:

- The incident service tells the copies of the incident controller from the impacts of the agents.
- The apiserver lets the incident controller resolve impacts and add copies. For the `Incident`s of custom resources,
  its webhook does this when it is on.

The chart sets the flag `--incident-controller-service-account` of the apiserver to the account of the incident
controller:

- `<namespace>:incident-controller` with `controllerManager.useServiceAccountCredentials: true`, the default.
- `<namespace>:controller-manager` with `controllerManager.useServiceAccountCredentials: false`.

When you run the apiserver with no chart, set this flag. Else the apiserver refuses the writes of the incident
controller as the writes of a user. After an escalation, it also refuses the reports of the node.

## Configuration

| Flag | Chart value | Default | Description |
| --- | --- | --- | --- |
| `--incident-ttl` | `controllerManager.incident.incidentTTL` | `336h` | The time with no activity before the delete of an `Incident` with no pause. The minimum is `1m`. |
| `--incident-qps` | `controllerManager.incident.qps` | `200` | The QPS of the client of the controller. |
| `--incident-burst` | `controllerManager.incident.burst` | `400` | The burst of the client of the controller. |
| `--incident-concurrent-reconciles` | `controllerManager.incident.concurrentReconciles` | `16` | The passes that run at the same time. The chart sets `64`. |
| `--incident-node-conditions` | `controllerManager.incident.nodeConditions` | `false` | Write a condition for each entry type of an `Incident` to its `Node`. It adds up to one write for each change of an `Incident`: raise `incident.qps` and `incident.burst`. |
| `--incident-node-state-label` | `controllerManager.incident.nodeStateLabel` | `false` | Write the state of the pipeline of an `Incident` to a label of its `Node`. It adds up to one write for each change of an `Incident`: raise `incident.qps` and `incident.burst`. |

The chart gives the controller rights on the `Node`s only for the writes that its values turn on. The alert
`AcceleratorHealthOpenFailureOld` reads the transition times of the Node conditions. Thus the chart adds it only with
`nodeConditions`.

## Related Documentation

- [Integrations](INTEGRATIONS.md) shows how to read the Node conditions and the state label.
- [Stop the Response](cancelling-breakfix.md) shows how to delete an `Incident` by hand.
