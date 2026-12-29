# Runbook: Node Condition Update Failures

## Overview

With its flags `--incident-node-conditions` and `--incident-node-state-label`, the incident controller writes the Node
conditions of each `Incident`, and the label `accelerator-health.node.x-k8s.io/state`. It writes them with a
server-side apply to the `Node`. When a write fails, the pass fails, and the controller tries again with a backoff.

## Symptoms

- A node has an open failure in its `Incident`, but no Node condition of the entry type.
- The state label does not follow the conditions of the stages.
- The alert `AcceleratorHealthReconcileErrors` fires with the label `controller="incident-controller"`.

## Procedure

### 1. Read the Log of the Controller

```bash
kubectl -n kube-accelerator-health-operator logs deployment/controller-manager | grep incident-controller
```

The error tells the cause:

| Error | Cause | What to do |
| --- | --- | --- |
| `429` | The kube-apiserver throttles the client. | See the alert `AcceleratorHealthClientThrottled` in [Controller-manager](controller-manager.md). |
| `403` | The ClusterRole of the incident controller lacks a right. | Upgrade the chart again, so that the RBAC is complete. |
| `404` | The `Node` is gone. | No action. The garbage collector deletes the `Incident` with its `Node`. |
| `409` | Another write changed the `Node` first. | No action. The next pass applies again. |
| A timeout or a refused connection | The kube-apiserver does not answer. | Check the kube-apiserver. |

### 2. Check the Rights

The ServiceAccount of the controller is `incident-controller`, or `controller-manager` with
`controllerManager.useServiceAccountCredentials: false`. Run each check only for the chart value that is on.

With `controllerManager.incident.nodeConditions`, check the right to patch the status of the Nodes:

```bash
kubectl auth can-i patch nodes --subresource=status \
  --as=system:serviceaccount:kube-accelerator-health-operator:incident-controller
```

With `controllerManager.incident.nodeStateLabel`, check the right to patch the Nodes:

```bash
kubectl auth can-i patch nodes \
  --as=system:serviceaccount:kube-accelerator-health-operator:incident-controller
```

The chart gives the right to patch `nodes/status` only with `nodeConditions`, and the right to patch `nodes` only with
`nodeStateLabel`. A flag that you set with no chart value has no right.

### 3. Check the Result

The conditions and the label of the node follow the `Incident` after the next pass:

```bash
kubectl describe node <node>
kubectl get node <node> -L accelerator-health.node.x-k8s.io/state
```

A condition of another manager is not a part of the pipeline. The controller writes only the types of the entries.
