# Runbook: Controller-manager

## Overview

The controller-manager runs the stages of the pipeline. Only the replica that holds the lease `controller-manager`
runs the controllers. This page covers these alerts:

| Alert | Fires when |
| --- | --- |
| `AcceleratorHealthNoLeader` | No replica holds the lease, or no replica runs, for 5 minutes. |
| `AcceleratorHealthReconcileErrors` | The passes of a controller fail for 15 minutes. |
| `AcceleratorHealthWorkqueueBacklog` | The queue of a controller holds more than 500 items for 15 minutes. |
| `AcceleratorHealthClientThrottled` | The client rate limiter of a pod delays 1% of its requests by more than 1 second. |

## No Leader

### 1. Check the Pods

```bash
kubectl -n kube-accelerator-health-operator get pods -l app.kubernetes.io/component=controller-manager
kubectl -n kube-accelerator-health-operator describe deployment controller-manager
```

A pod that does not start shows the cause in its events and in its log. A bad `PipelinePolicy` stops the start: the
log names the rule.

### 2. Check the Lease

```bash
kubectl -n kube-accelerator-health-operator get lease controller-manager -o yaml
```

The field `spec.holderIdentity` names the leader. When it names a pod that is gone, a new leader takes the lease after
its duration. A pod that cannot renew the lease loses it, and stops. Check the connection of the pods to the
kube-apiserver.

## Failed Passes

The alert names the controller. Read the log of the leader, and find the errors of that controller:

```bash
kubectl -n kube-accelerator-health-operator logs deployment/controller-manager | grep <controller>
```

The condition of the stage on the `Incident` also shows the error, for example the message of `Drained`. The table
gives the common causes:

| Error | Cause | What to do |
| --- | --- | --- |
| `forbidden` | The ClusterRole of the controller lacks a right. | Upgrade the chart again. |
| `the object has been modified` | Another write changed the object first. | No action, when it does not last. |
| `Too Many Requests` or a timeout | The kube-apiserver has too much load. | See [Throttled Clients](#throttled-clients). |
| `failed to evaluate the rules` | A rule of a `PipelinePolicy` reads a field that the input lacks. | Correct the rule, and restart. |

The page of the stage tells more about its errors: [Quarantined Nodes](quarantined-nodes.md) and
[Node Condition Update Failures](node-condition-update-failures.md).

## A Long Queue

A long queue tells that the controller is slower than the changes of the `Incident`s. Check these points:

1. Do the passes fail? A failed pass goes back to the queue. Fix the errors first.
2. Does the client of the controller wait? See [Throttled Clients](#throttled-clients).
3. Does the pod have enough CPU? Check its usage against its limit.

Raise the number of the passes of the controller with the chart value `concurrentReconciles` of its section, such as
`controllerManager.drainer.concurrentReconciles`.

## Throttled Clients

Each controller has a client with its own QPS and burst, such as `controllerManager.drainer.qps` and `burst`. The
alert names the pod. Find the controller whose client waits:

```promql
histogram_quantile(0.99, sum by (le, verb) (rate(rest_client_rate_limiter_duration_seconds_bucket{pod="<pod>"}[5m])))
```

Raise the QPS and the burst of that controller. Also check the API Priority and Fairness of the cluster: the chart
value `controllerManager.flowControl` sets the share of the seats of the pipeline.
