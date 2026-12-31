# Runbook: Controller-manager

## Overview

The controller-manager runs the stages of the pipeline. Only the replica that holds the lease `controller-manager`
runs the controllers. This page covers these alerts:

| Alert | Fires when |
| --- | --- |
| `AcceleratorHealthNoLeader` | No replica holds the lease, or no replica runs, for 5 minutes. |
| `AcceleratorHealthReconcileErrors` | The reconciles of a controller fail for 15 minutes. |
| `AcceleratorHealthWorkqueueBacklog` | The queue of a controller holds more than 500 items for 15 minutes. |
| `AcceleratorHealthClientThrottled` | The client rate limiter of a pod delays 1% of its requests by more than 1 second. |

It also covers a controller-manager that stops 2 minutes after each start: see
[Restarts After 2 Minutes](#restarts-after-2-minutes).

## No Leader

The alert fires in two cases:

- The gauge `leader_election_master_status` is 0 on each replica: no replica holds the lease.
- The series is absent: Prometheus gets no metrics of the controller-manager. Either no replica runs, or the scrape
  fails while a leader runs.

When the lease renews, a leader runs: its `spec.renewTime` is recent. Then check the scrape target first: the
`PodMonitor`, the token of the ServiceAccount `metrics-reader`, and the `NetworkPolicy`. See
[Metrics Configuration](../METRICS.md#metrics-configuration).

```bash
kubectl -n kube-accelerator-health-operator get lease controller-manager -o jsonpath='{.spec.holderIdentity} {.spec.renewTime}{"\n"}'
```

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

## Failed Reconciles

The alert names the controller. Find the pods whose reconciles fail:

```promql
sum by (controller, pod) (rate(controller_runtime_reconcile_errors_total{namespace="kube-accelerator-health-operator"}[10m])) > 0
```

The controller `pod-device-mapper` runs in each node-agent pod. For it, read the log of the node-agent pod that the
query names:

```bash
kubectl -n kube-accelerator-health-operator logs <node-agent pod> | grep -i error
```

The other controllers run in the leader of the controller-manager. Read the log of the leader, and find the errors of
the controller. The lease names the leader before the character `_`:

```bash
LEADER=$(kubectl -n kube-accelerator-health-operator get lease controller-manager -o jsonpath='{.spec.holderIdentity}' | cut -d_ -f1)
kubectl -n kube-accelerator-health-operator logs "$LEADER" | grep <controller>
```

The condition of the stage on the `Incident` also shows the error, for example the message of `Drained`. The table
gives the common causes:

| Error | Cause | What to do |
| --- | --- | --- |
| `forbidden` | The ClusterRole of the controller lacks a right. | Upgrade the chart again. |
| `the object has been modified` | Another write changed the object first. | No action, when it does not last. |
| `Too Many Requests` or a timeout | The kube-apiserver has too much load. | See [Throttled Clients](#throttled-clients). |
| `failed to evaluate the rules` | A rule of a `PipelinePolicy` reads a field that the input lacks. | Correct the rule, and restart. |

The page of the stage tells more about its errors: [Quarantined Nodes](quarantined-nodes.md). Each controller also
writes a `Warning` Event on the object of a failed reconcile. See
[Read the Events of a Stage](../INTEGRATIONS.md#read-the-events-of-a-stage).

## A Long Queue

A long queue tells that the controller is slower than the changes of the `Incident`s. Check these points:

1. Do the reconciles fail? A failed reconcile goes back to the queue. Fix the errors first.
2. Does the client of the controller wait? See [Throttled Clients](#throttled-clients).
3. Does the pod have enough CPU? Check its usage against its limit.

Raise the number of the reconciles of the controller with the chart value `concurrentReconciles` of its section, such as
`controllerManager.drainer.concurrentReconciles`. In the database mode, also raise
`apiserver.maxMutatingRequestsInFlight`, so that the apiserver does not answer the writes with `429`. See
[Requests in Flight](../configuration/apiserver.md#requests-in-flight).

## Throttled Clients

Each controller has a client with its own QPS and burst, such as `controllerManager.drainer.qps` and `burst`. The
alert names the pod. The controllers of the pod share the metric of the client waits, which has no label of the
controller. Thus this query gives the waits of each HTTP verb, not of each controller:

```promql
histogram_quantile(0.99, sum by (le, verb) (rate(rest_client_rate_limiter_duration_seconds_bucket{pod="<pod>"}[5m])))
```

To find the controller that falls behind, compare the queue and the reconciles of each controller:

```promql
max by (controller) (workqueue_depth{pod="<pod>"})
sum by (controller) (rate(controller_runtime_reconcile_total{pod="<pod>"}[5m]))
```

A controller whose queue grows while the rate of its reconciles stays flat falls behind. Raise the QPS and the burst of
that controller only. Also check the API Priority and Fairness of the cluster: the chart value
`controllerManager.flowControl` sets the share of the seats of the pipeline.

## Restarts After 2 Minutes

The pods of the controller-manager restart again and again. Each stop comes about 2 minutes after the start of the
controllers. Before the stop, the leader logs the message `Could not wait for Cache to sync` of controller-runtime, with
an error such as this one:

```text
failed to wait for validation caches to sync kind source: *unstructured.Unstructured[certification.example.com/v1alpha1 Certification]: timed out waiting for cache to be synced for kind source: *unstructured.Unstructured[certification.example.com/v1alpha1 Certification]
```

Then the process ends with the message `command failed`, and the same error after
`failed to run the controller-manager: failed to run the manager:`.

The kind in the brackets is the kind of the template of a `ValidationTest` for a test runner. The cache of the
controller-manager watches each runner kind, but no `ClusterRole` gives it the verbs `list` and `watch` on this kind.
Before the error, the log also shows the message `Failed to watch` with a `forbidden` error for this kind.

To fix it, give the verbs `list`, `watch`, `create`, `delete` and `patch` on the kind in a `ClusterRole` with the label
`accelerator-health.node.x-k8s.io/aggregate-to-validation: "true"`, as [RBAC](../validation-runner.md#rbac) shows. The
next start of the pod then fills the cache.
