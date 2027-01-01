# Controller-manager Configuration

## Overview

The controller-manager runs the controllers of the pipeline in one process. The replicas elect a leader with one lease,
and only the leader runs the controllers. This document describes its chart values and its flags.

## Configuration Reference

### Controllers

```yaml
controllerManager:
  controllers: ["*"]
```

The value sets `--controllers`: `*` runs each controller but `incidentreport`, `<name>` runs one controller, and
`-<name>` stops one controller. The controllers are `quarantine`, `drainer`, `logcollector`, `remediation`,
`validation`, `newnode`, `newnodegate`, `preflight`, `incident` and `incidentreport`.

The `incidentreport` controller deletes each `IncidentReport` of the history in custom resources one hour after its
creation. It reads only the metadata of the reports from the shared cache, and sends one delete for each report, with a
UID precondition. With `apiserver.history.enabled` and `apiserver.history.storage: crd`, the chart adds it to the value:
the default value then gives `--controllers=*,incidentreport`. Its `ClusterRole` `<namespace>-incidentreport-controller`
has only `delete` on the `incidentreports`. The shared cache lists and watches them with the `ClusterRole`
`<namespace>-controller-manager`.

Keep the controllers together:

- The `drainer`, `logcollector` and `remediation` controllers need the `quarantine` controller in the same process,
  because it keeps the circuit breakers. Without it, the start stops with an error.
- The remediation starts only after the log collection, so it needs the `logcollector` controller.
- The `validation` controller runs the tests of the remediation and of the `newnode` controller.
- The `newnodegate` controller removes the gate taint of the new nodes of the `newnode` controller.

### Replicas and Leader Election

```yaml
controllerManager:
  replicas: 1
```

The replicas elect a leader with the lease `controller-manager` in the namespace of the release. The leader releases the
lease when it stops, so another replica takes over before the lease expires. At shutdown, the manager waits up to 20
seconds for the reconciles that run. Thus the termination grace period of the pod must be longer.

The long defaults keep the leader during a slow API. A renewal reads and writes the `Lease`. During a backlog of 10,000
`Incident`s, a measurement saw each call take up to 7.5 seconds. Two renewals then fit in the renew deadline of 40
seconds. With a renew deadline of 10 seconds, the leader lost its lease, and all the controllers stopped.

The cost: a leader can stop with no release of the lease, such as at a crash. Then another replica takes over 55 to 82
seconds later. The leader renews the lease each 5 seconds. Another replica reads the lease each 5 to 11 seconds: the
retry period of 5 seconds, plus a random part of up to 1.2 times that period. It takes the lease at its first read 60
seconds or more after it saw the last renewal.

| Flag | Default | Description |
| --- | --- | --- |
| `--leader-elect` | `true` | Elect a leader before the controllers start. |
| `--leader-elect-lease-duration` | `60s` | The time that a candidate waits after the last renewal of the leader. |
| `--leader-elect-renew-deadline` | `40s` | The time in which the leader must renew its lease. |
| `--leader-elect-retry-period` | `5s` | The time between two tries to get or renew the lease. |
| `--leader-elect-resource-namespace` | The namespace of the pod | The namespace of the lease. The chart sets the namespace of the release. |

### Credentials of Each Controller

Each controller uses the token of its own ServiceAccount, `<controller>-controller`. Thus the audit log of the
kube-apiserver tells which controller sent each request. Each controller has only its own rights.

### Kubernetes Clients

Each controller has a client of its own, with its own QPS and burst. The defaults come from a scale test, so that each
controller keeps up with 100 nodes a second:

| Controller | QPS value | Burst value | Default QPS | Default burst | Concurrent reconciles |
| --- | --- | --- | --- | --- | --- |
| Shared client | `kubeAPIQPS` | `kubeAPIBurst` | `20` | `40` | |
| `quarantine` | `quarantine.qps` | `quarantine.burst` | `300` | `600` | `quarantine.concurrentReconciles` |
| `drainer` | `drainer.qps` | `drainer.burst` | `500` | `1000` | `drainer.concurrentReconciles` |
| `logcollector` | `logCollector.qps` | `logCollector.burst` | `300` | `600` | `logCollector.concurrentReconciles` |
| `remediation` | `remediation.qps` | `remediation.burst` | `500` | `1000` | `remediation.concurrentReconciles` |
| `validation` | `validation.qps` | `validation.burst` | `700` | `1400` | `validation.concurrentReconciles` |
| `newnode` | `newNode.qps` | `newNode.burst` | `200` | `400` | 1, no flag |
| `newnodegate` | `newNodeGate.qps` | `newNodeGate.burst` | `300` | `600` | `newNodeGate.concurrentReconciles` |
| `preflight` | `preflight.qps` | `preflight.burst` | `200` | `400` | `preflight.concurrentReconciles` |
| `incident` | `incident.qps` | `incident.burst` | `200` | `400` | `incident.concurrentReconciles` |
| `incidentreport` | `incidentReport.qps` | `incidentReport.burst` | `400` | `800` | `incidentReport.concurrentReconciles` |

The values are under `controllerManager`. The shared client serves the informers, the leader election and the token
requests.

The incident controller sends about 2 writes for each `Incident`: the resolve after a passed validation, and the delete
after the unquarantine.

The chart runs 64 reconciles at the same time for each of the five controllers of the `Incident`s: `quarantine`,
`drainer`, `logcollector`, `remediation` and `incident`. Each other controller with a flag of concurrent reconciles runs
16 reconciles, the default of the flags.

A reconcile of these five controllers waits for its writes of the `Incident`. Thus more reconciles keep more writes in
flight. In a measurement at 50 new `Incident`s a second, 64 reconciles in place of 16 raised the completed `Incident`s
from 36 to 47 a second. In the database mode, the apiserver then needs a higher limit of the write requests in flight.
See [Requests in Flight](apiserver.md#requests-in-flight).

The newnode controller keeps its batches of new nodes in memory. Thus it runs one reconcile at a time, with no flag of
concurrent reconciles. Near a bound of a circuit breaker, the order of the quarantine reconciles decides which nodes the
breaker admits. The order of the reports does not.

### Events

Each controller writes Events on the object of its reconcile, with a core/v1 recorder on its own client. A `Warning`
Event tells a failed reconcile, or a change of a condition to the reason `Failed`. A `Normal` Event tells each other
new status or reason of a condition: the condition of a stage on an `Incident`, or `Validated` on a
`ValidationRequest`. Each controller writes at most 5 `Warning` Events and 5 `Normal` Events a second. No flag and no
chart value changes these limits.

Each limit has its own token bucket, so the `Normal` Events never take the budget of the failures. The QPS of the
client of a controller must be at least the sum of its two limits. The Events of an object with no namespace are in
the namespace `default`. The Events of a gang ConfigMap are in its namespace. The chart binds the `ClusterRole`
`<namespace>-controller-events` to the ServiceAccount of each controller. See
[Read the Events of a Stage](../INTEGRATIONS.md#read-the-events-of-a-stage) for each reason and the cost at scale.

### API Priority and Fairness

```yaml
controllerManager:
  flowControl:
    enabled: true
    nominalConcurrencyShares: 30
    lendablePercent: 50
```

The chart creates one `PriorityLevelConfiguration` and one `FlowSchema` for the ServiceAccounts of the release: the
controller-manager, each controller, the apiserver and the node-agent. The `FlowSchema` gives each ServiceAccount a
flow of its own. Thus a burst of one controller does not slow the other controllers.

The priority level has 64 queues of 250 requests, and each flow uses 8 of them. Thus one flow can hold 2,000 requests
in its queues. A burst of the incident service, such as on a bad day of many reports, waits there in place of a
refusal.

All the node-agent pods use one ServiceAccount, so they share one flow. A burst of the node-agents, such as at a rollout of the `DaemonSet`, does not
slow the controllers. A second `FlowSchema` sends the lease requests of the leader election to the built-in priority
level `leader-election`. 30 of the 245 shares of the built-in levels give about 11% of the seats of each API server.

With `flowControl.enabled` set to `false`, the built-in `FlowSchema` `service-accounts` applies. It sends the
requests of the ServiceAccounts of the release to the built-in priority level `workload-low`.

In the database mode, the controllers send their requests of the `Incident`s straight to the apiserver. These requests
pass no `FlowSchema`. The limit of write requests in flight of the apiserver applies to them. See
[The Direct Path of the Controllers](../apiserver.md#the-direct-path-of-the-controllers).

### Resources and Vertical Scaling

```yaml
controllerManager:
  resources:
    requests:
      cpu: 500m
      memory: 1Gi
    limits:
      cpu: "4"
      memory: 8Gi
  verticalPodAutoscaler:
    enabled: true
    maxAllowed:
      cpu: "2"
      memory: 4Gi
```

The default resources are for a cluster of 50,000 nodes, with an `Incident` with unresolved impacts on 9% of the nodes.
The 9% is an input of the size only: a rule has no circuit breaker by default, so nothing keeps the quarantines below
it. Set `maxQuarantined` or `maxQuarantinedInWindow` in the circuit breaker of each rule that quarantines nodes. See
[Circuit Breakers](../circuit-breaker.md).

The CPU limit of 4 cores lets the reconciles of the controllers run at the same time. A measurement sent 20 new
`Incident`s a second. With a CPU limit of 1 core, the CPU quota throttled the process in 53% of its periods. With 4
cores, it throttled no period.

When the cluster serves the API `autoscaling.k8s.io/v1` `VerticalPodAutoscaler`, the chart creates one for the
controller-manager. The `VerticalPodAutoscaler` sets the requests from `resources.requests` up to `maxAllowed`: the
size for 100,000 nodes. It changes only the requests (`controlledValues: RequestsOnly`), so the limits stay at
`resources.limits`. A resize in place keeps the process and its lease. A resize by eviction restarts the pod.

The memory limit of 8Gi covers a mass event. For 50,000 new `Incident`s at once, the final measurement estimated at
most 4.9 GiB of memory.

> [!NOTE]
> With no `VerticalPodAutoscaler`, the requests stay at the default. They cover 50,000 nodes, but not 100,000 nodes.
> For such a fleet, set larger requests, such as a memory request of 4Gi.

The small pods of the pipeline also have CPU limits: the node-agent and the log collector pods. A burst can slow them.
To give them more CPU, raise the request and the limit together. See [Node-agent Configuration](node-agent.md) and
[Log Collection](../log-collection.md).

### Serving

```yaml
controllerManager:
  metricsPort: 8443
  healthPort: 8081
  startupSeconds: 300
  logLevel: 2
```

| Value | Flag | Description |
| --- | --- | --- |
| `metricsPort` | `--metrics-bind-address` | The port of the metrics endpoint, with HTTPS. |
| | `--metrics-secure` | Serve the metrics over HTTPS, with authentication and authorization. The default is `true`. |
| `healthPort` | `--health-probe-bind-address` | The port of `/healthz` and `/readyz`. |
| `startupSeconds` | | The most seconds that the start of a pod can take before `/healthz` passes. |
| `logLevel` | `--v` | The log verbosity. At 2, each controller logs each object that it reconciles. At 4, it also logs each reconcile that the lock of an `Incident` refuses. |

The health server starts after the policies, the files and the setup of the controllers. The startup probe checks
`/healthz` each 10 seconds, and the liveness probe starts only after the start. Thus a slow start does not restart
the pod.

The metrics endpoint has a self-signed certificate. A request needs a token with the right to get the non-resource URL
`/metrics`.

### Other Flags

| Flag | Chart | Description |
| --- | --- | --- |
| `--apiserver-url` | `https://apiserver.<namespace>.svc:443` in the database mode | The URL of the apiserver. With a URL, the controllers read and write the `Incident`s in the API group of the apiserver, and its requests go straight to it. |
| `--apiserver-ca-file` | The CA of the ConfigMap `apiserver-ca` in the database mode | The file of the CA bundle of the certificate of the apiserver. Required with `--apiserver-url`. |
| `--service-account-namespace` | The namespace of the pod | The namespace of the ServiceAccounts of the controllers. |
| `--validation-test-dirs` | From `validationTests.configMaps` | The folders of the `ValidationTest`s. |
| `--tracing-config-file` | From `tracing` | The `TracingConfiguration` of the traces. |
| `--kubeconfig` | None | The kubeconfig file. With no path, the in-cluster configuration. |
| `--cache-sync-timeout` | `cacheSyncTimeout`: `2m` | The longest wait for an informer of the shared cache to sync, at the start and for each controller. After it, the process stops with an error that names the kinds. Raise it for a large cluster. |

### Controller Flags

The flags of each controller are on the pages of the controllers:

- Quarantine: [Quarantine Configuration](quarantine.md#flags).
- Drain: [Drain Configuration](drainer.md#flags).
- Log collection: [Log Collection](../log-collection.md#configuration).
- Remediation: [Remediation Configuration](remediation.md#flags).
- Validation and new nodes: [Lifecycle Configuration](lifecycle.md#flags).
- Preflight: [Preflight Configuration](preflight.md#flags).
- Incident controller: [Incident Controller](../incident-controller.md#configuration).
- The `incidentreport` controller: [Kubernetes Clients](#kubernetes-clients).

## Policies at the Start

The manager reads the `PipelinePolicy`s, the `LifecyclePolicy`s, the device kinds and the `ValidationTest`s once, at
its start. A bad rule stops the start. After a change, restart the controller-manager:

```bash
kubectl -n kube-accelerator-health-operator rollout restart deployment/controller-manager
```

## The Cache

The manager has one cache for all the controllers. For each kind, the cache keeps only the fields that a controller
reads, also when the controller does not run. The rules of the policies give the label and annotation keys of the
`Node`s that the cache keeps. The cache never keeps the managed fields. Thus a rule never sees them.
