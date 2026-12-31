# Runbook: Quarantined Nodes

## Overview

Use this page when a node stays in the pipeline too long. These alerts fire for such a node:

| Alert | Fires when |
| --- | --- |
| `AcceleratorHealthDrainTooLong` | A drain waits for its pods for more than two hours. The time of a pause, and a drain of an older generation, do not count. |
| `AcceleratorHealthRemediationFailed` | The remediation of a node failed, and the quarantine stage holds the node. The label `node` names the node. Go to step 6. |

Only `AcceleratorHealthRemediationFailed` names the node. `AcceleratorHealthDrainTooLong` keeps the longest drain of
each namespace, so it has no label `node`. To find the nodes of the long drains, run this query in Prometheus. Then
read the `Incident` of each node in the result:

```promql
time() - accelerator_health_incident_drain_start_time_seconds{namespace="<release namespace>"} > 7200
```

The gauge `accelerator_health_incident_state` of the incident controller shows the state of each quarantined node. The
conditions of the `Incident` tell the stage in each case, and why it waits.

## Procedure

### 1. Find the Nodes and Their State

List the cordoned nodes and the `Incident`s. The columns of `kubectl get incidents` show the reason of the condition of
each stage:

```bash
kubectl get nodes --field-selector spec.unschedulable=true
kubectl get incidents
```

This query gives the state of each quarantined node:

```promql
accelerator_health_incident_state == 1
```

A cordoned node with no series of the state has no current state in the pipeline: no `Incident` of the node holds a
quarantine. It can still have the marks of an old quarantine, because the delete of an `Incident` leaves them. Before
you unquarantine such a node, find the cause of its cordon:

- An operator deleted its `Incident`: the audit log of the kube-apiserver, or of the apiserver in the database mode, has
  the delete.
- The TTL rule deleted its `Incident`: the log of the incident controller has the line `Deleted the Incident` with the
  node, and `accelerator_health_ttl_incident_deletions_total` grows.
- A maintenance, or another system, cordoned the node.

### 2. Read the Incident of the Node

```bash
kubectl get incident <node> -o yaml
```

Read the conditions `Quarantined`, `Drained`, `LogCollected` and `Remediated`. The message of the latest stage tells
why it waits. The field `spec.responsePaused` tells whether an operator paused the response.

### 3. Act on the State

The state comes from the latest stage condition of the `Incident` at the generation of `Quarantined`. See
[Gauges of the Node](../incident-controller.md#gauges-of-the-node).

| State | Cause | What to do |
| --- | --- | --- |
| `quarantined` | No later stage started. No drain rule matches, or the drain is off. | Check the drain policy of the `PipelinePolicy`. |
| `draining` | Pods stay on the node. | Go to step 4. |
| `drain-failed` | The drain cannot plan or run. | Read the message of `Drained`. Correct the rule or the pods. The drainer tries again. |
| `drain-succeeded` | The pod of the log collection runs. It stops after 5 minutes. | See [Log Collection Failures](log-collection-failures.md). |
| `log-collecting` | The pod of the log collection runs, or the stage tries again after an error. | Read the message of `LogCollected`. See [Log Collection Failures](log-collection-failures.md). |
| `remediating` | A repair or its validation runs. | Go to step 5. |
| `remediation-failed` | The repair failed. | Repair the node by hand, then go to step 6. |
| `remediation-succeeded` | `Remediated` is `Succeeded`. The quarantine holds until the agents resolve the impacts. | Check that the health checks of the node run. Read the unresolved impacts of the `Incident`, and the agent of each. |

### 4. Find the Pods That Stay

List the pods of the node, and read the `podPolicies` of the drain policy:

```bash
kubectl get pods -A --field-selector spec.nodeName=<node>
kubectl get poddisruptionbudgets -A
```

These causes keep `Drained` `InProgress`:

- A `PodDisruptionBudget` refuses the evictions of the mode `Evict`. The metric
  `accelerator_health_drainer_pod_evictions_total{result="pdb_blocked"}` grows.
- A pod of the mode `WaitForCompletion` does not exit by itself, such as a pod of a StatefulSet.
- A drain plugin does not end a `DrainRequest` of the mode `External`.

Move or end the pods by hand, or change the pod policy of the rule. A changed rule acts only on a new generation of the
`Incident`: the drain keeps the plan of the current generation, also after a restart. To use the changed rule now,
restart the controller-manager, so that it reads the policy again. Then pause and resume the `Incident`, and check the
new plan:

```bash
kubectl -n kube-accelerator-health-operator rollout restart deployment/controller-manager
kubectl -n kube-accelerator-health-operator rollout status deployment/controller-manager
kubectl patch incident <node> --type=merge -p '{"spec":{"responsePaused":true}}'
kubectl patch incident <node> --type=merge -p '{"spec":{"responsePaused":false}}'
kubectl get incident <node> -o jsonpath='{.status.drain.plan}'
```

### 5. Check a Repair That Runs

```bash
kubectl get remediationrequests -o wide
kubectl get validationrequests -o wide
```

Find the requests of the node. A plugin runs each `RemediationRequest`. Read the log of the plugin when a request
does not end.

### 6. End the Response by Hand

After a failed remediation, the quarantine stage holds the node. A later `RESOLVED` report does not unquarantine it. The
metric `accelerator_health_incident_remediation_failed_time_seconds` has a series for each such node. First check that
the node works: run its health checks, or the tests of its `ValidationTest`s.

To return a node to service after a repair by hand, record the quarantine plan of its `Incident`, and delete the
`Incident`. Then remove only the marks of the plan, and keep a cordon that the plan does not have. See [How to
Delete](../cancelling-breakfix.md#how-to-delete). The next report of an unresolved failure starts a new response.
