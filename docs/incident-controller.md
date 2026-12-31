# Incident Controller

## Overview

The incident controller ends the `Incident`s. It does these jobs:

- It deletes the `Incident`s with no impact one minute after their creation, and the `Incident`s that a TTL rule
  matches.
- It resolves the impacts with validation tests after the remediation and its tests succeed.
- It copies the impacts of an escalation into the node entry.
- It shows the open failures and the state of the pipeline of each node in two gauges.

The controller does not write to the `Node`s.

### Why Do You Need This?

- **Visible failures**: dashboards and alerts read the gauges of the controller. They need no kube-state-metrics, and
  they work in each storage mode.
- **One record for each failure**: an `Incident` goes after its node returns to service, so the next failure starts
  clean.
- **Tests that end a failure**: an agent that cannot judge the health of an entity names a test. The incident
  controller resolves the impact after the remediation and its tests succeed.

## How It Works

Each reconcile plans the first action that applies to one `Incident`, and then applies it with one write. The write
starts the next reconcile, so the actions run in this order:

1. **Reap**: delete the `Incident`. It has no impact one minute after its creation, or a TTL rule matches.
2. **Resolve**: `Remediated` is `Succeeded` at the generation of the `Incident`. Resolve the open impacts with
   validation tests.
3. **Escalate**: a copy differs from its `Escalation` requests. Apply the copies, and keep them in sync with their
   sources.

With no action, the reconcile requeues at the wait of the TTL rule. The controller skips an `Incident` with a deletion
timestamp. A pause with `spec.responsePaused: true` stops the action Resolve and the TTL rule of no activity.

The controller adds no finalizer, and it reads and writes no `Node`. Each write has the UID and the `resourceVersion`
of the `Incident` that the reconcile read. Thus a write from a stale cache gets a conflict.

### Gauges of the Node

At the end of each reconcile, the controller sets the gauges of the node from the `Incident`. When the `Incident` is
gone, it deletes them. The gauges need no kube-state-metrics, and they work in each storage mode:

| Gauge | Labels | Series |
| --- | --- | --- |
| `accelerator_health_incident_entry_open` | `node`, `type`, `reason` | The value 1 for each entry type and impact reason with an open impact. Two open reasons give two series. |
| `accelerator_health_incident_state` | `node`, `state` | The value 1 for the state of the pipeline on the node, while `Quarantined` is `True`. |

The state comes from the stage conditions at the generation of `Quarantined`, the latest stage first:

| Value | Description |
| --- | --- |
| `quarantined` | The quarantine stage quarantined the node. No later stage started, or the drain stopped. |
| `draining` | The drain moves the pods. |
| `drain-succeeded` | The drain ended. The pod of the log collection can run. |
| `drain-failed` | The drain cannot run. |
| `log-collecting` | The pod of the log collection runs, or the stage tries again after an error. |
| `log-collection-succeeded` | The log collection ended. |
| `remediating` | The remediation or its validation runs. |
| `remediation-succeeded` | The remediation succeeded, and its tests passed, if it had tests. |
| `remediation-failed` | The remediation failed. |

A node with no quarantine has no series of the state. The state follows the conditions, with no checks of the
transitions. Rarely, it shows an earlier stage while the remediation ends older steps.

```promql
# The nodes with an open failure
accelerator_health_incident_entry_open == 1

# The nodes that drain
accelerator_health_incident_state{state="draining"} == 1

# The number of the nodes in each state
sum by (state) (accelerator_health_incident_state)
```

`kubectl get incidents` shows the reason of each stage condition in the columns `Quarantined`, `Drained`,
`LogCollected` and `Remediated`. It also shows the columns `Paused` and `Age`. The columns are the same in each storage
mode.

### TTL Rules

The controller deletes an `Incident` in these cases:

| Rule | When |
| --- | --- |
| No impact | No entry has an impact one minute after the creation of the `Incident`, also with a pause. The incident service creates such an `Incident` before the first apply of a call. The call writes its first impact well within that minute. A call that ends first leaves it. |
| Release | Each impact has `resolved: true`, and the quarantine stage released the node: `Quarantined` has the reason `Unquarantined`. |
| No activity | No stage condition changed for the TTL, 14 days by default. A paused `Incident` does not expire. |

Each delete has the UID and the `resourceVersion` of the `Incident` that the reconcile read. Thus it never deletes an
`Incident` that a call changed after the read. A reconcile of a younger empty `Incident` waits until the end of its
minute.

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
- The copy is open while one of its sources is open. Only a request with the current revision of its source counts.
  A request of an earlier failure leaves the copy resolved. Thus a repeated failure first gets the steps of its device.
- The revision of the copy is 1, plus one for each reopen of its sources. A new escalation of a repeated failure gives
  the copy this revision and the tests of the source. The apiserver lets the incident controller change these fields only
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
| `--incident-concurrent-reconciles` | `controllerManager.incident.concurrentReconciles` | `16` | The reconciles that run at the same time. The chart sets `64`. |

The chart gives the controller no rights on the `Node`s.

## Related Documentation

- [Integrations](INTEGRATIONS.md) shows how to read the failures and the state of a node.
- [Metrics](METRICS.md) lists the metrics of the controller.
- [Stop the Response](cancelling-breakfix.md) shows how to delete an `Incident` by hand.
