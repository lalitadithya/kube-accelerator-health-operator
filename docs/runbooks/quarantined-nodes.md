# Runbook: Quarantined Nodes

## Overview

Use this page when a node stays in the pipeline too long. The alert `AcceleratorHealthDrainTooLong` fires when a drain
waits for its pods for more than two hours. The time of a pause, and a drain of an older generation, do not count.

The label `accelerator-health.node.x-k8s.io/state` shows the stage of each node. The conditions of the `Incident`
tell why the stage waits.

## Procedure

### 1. Find the Nodes and Their State

```bash
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
```

A node with no label has no quarantine of the pipeline. Another system cordoned such a node. Do not use this page for
it.

### 2. Read the Incident of the Node

```bash
kubectl get incident <node> -o yaml
```

Read the conditions `Quarantined`, `Drained`, `LogCollected` and `Remediated`. The message of the latest stage tells
why it waits. The field `spec.responsePaused` tells whether an operator paused the response.

### 3. Act on the State

| State | Cause | What to do |
| --- | --- | --- |
| `quarantined` | No later stage started. No drain rule matches, or the drain is off. | Check the drain section of the `PipelinePolicy`. |
| `draining` | Pods stay on the node. | Go to step 4. |
| `drain-failed` | The drain cannot plan or run. | Read the message of `Drained`. Correct the rule or the pods. The drainer tries again. |
| `log-collecting` | The pod of the log collection runs. It stops after 5 minutes. | See [Log Collection Failures](log-collection-failures.md). |
| `remediating` | A repair or its validation runs. | Go to step 5. |
| `remediation-failed` | The repair failed. | Repair the node by hand, then go to step 6. |
| `remediation-succeeded` | The repair ended. The quarantine holds until the agents resolve the failures. | Check that the health checks of the node run. See [Node Conditions](node-conditions.md). |

### 4. Find the Pods That Stay

List the pods of the node, and read the pod policies of the drain section:

```bash
kubectl get pods -A --field-selector spec.nodeName=<node>
kubectl get poddisruptionbudgets -A
```

These causes keep a drain open:

- A `PodDisruptionBudget` refuses the evictions of the mode `Evict`. The metric
  `accelerator_health_drainer_pod_evictions_total{result="pdb_blocked"}` grows.
- A pod of the mode `WaitForCompletion` does not exit by itself, such as a pod of a StatefulSet.
- A drain plugin does not end a `DrainRequest` of the mode `External`.

Move or end the pods by hand, or change the pod policy of the rule. Then restart the controller-manager, so that it
reads the policy again.

### 5. Check a Repair That Runs

```bash
kubectl get remediationrequests -o wide
kubectl get validationrequests -o wide
```

Find the requests of the node. A plugin runs each `RemediationRequest`. Read the log of the plugin when a request
does not end.

### 6. End the Response by Hand

To return a node to service after a repair by hand, delete its `Incident`, and lift the quarantine:

```bash
kubectl delete incident <node>
kubectl uncordon <node>
```

Remove the taints and the labels of the quarantine by hand. The next report of an open failure starts a new
response. See [Stop the Response](../cancelling-breakfix.md).
