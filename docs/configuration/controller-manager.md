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

The value sets `--controllers`: `*` runs each controller, `<name>` runs one controller, and `-<name>` stops one
controller. The controllers are `quarantine`, `drainer`, `logcollector`, `remediation`, `lifecycle`, `preflight` and
`incident`.

Keep the controllers together:

- The `drainer`, `logcollector` and `remediation` controllers need the `quarantine` controller in the same process,
  because it keeps the circuit breakers. Without it, the start stops with an error.
- The remediation starts only after the log collection, so it needs the `logcollector` controller.
- The `incident` controller removes the records of the deleted `Incident`s from the memory of the other controllers.
- The `lifecycle` controller runs the tests of the remediation.

### Replicas and Leader Election

```yaml
controllerManager:
  replicas: 1
```

The replicas elect a leader with the lease `controller-manager` in the namespace of the release. The leader releases the
lease when it stops, so another replica takes over before the lease expires. At shutdown, the manager waits up to 20
seconds for the passes that run. Thus the termination grace period of the pod must be longer.

| Flag | Default | Description |
| --- | --- | --- |
| `--leader-elect` | `true` | Elect a leader before the controllers start. |
| `--leader-elect-lease-duration` | `15s` | The time that a candidate waits after the last renewal of the leader. |
| `--leader-elect-renew-deadline` | `10s` | The time in which the leader must renew its lease. |
| `--leader-elect-retry-period` | `2s` | The time between two tries to get or renew the lease. |
| `--leader-elect-resource-namespace` | The namespace of the pod | The namespace of the lease. The chart sets the namespace of the release. |

### Credentials of Each Controller

```yaml
controllerManager:
  useServiceAccountCredentials: true
```

With `useServiceAccountCredentials` (`--use-service-account-credentials`), each controller uses the token of its own
ServiceAccount, `<controller>-controller`. Thus the audit log of the kube-apiserver tells which controller sent each
request. Each controller has only its own rights. With `false`, each controller uses the ServiceAccount
`controller-manager`.

### Kubernetes Clients

Each controller has a client of its own, with its own QPS and burst. The defaults come from a scale test, so that each
controller keeps up with 100 nodes a second:

| Controller | QPS value | Burst value | Default QPS | Default burst | Concurrent passes |
| --- | --- | --- | --- | --- | --- |
| Shared client | `kubeAPIQPS` | `kubeAPIBurst` | `20` | `40` | |
| `quarantine` | `quarantine.qps` | `quarantine.burst` | `300` | `600` | `quarantine.concurrentReconciles` |
| `drainer` | `drainer.qps` | `drainer.burst` | `500` | `1000` | `drainer.concurrentReconciles` |
| `logcollector` | `logCollector.qps` | `logCollector.burst` | `300` | `600` | `logCollector.concurrentReconciles` |
| `remediation` | `remediation.qps` | `remediation.burst` | `500` | `1000` | `remediation.concurrentReconciles` |
| `lifecycle` | `lifecycle.qps` | `lifecycle.burst` | `700` | `1400` | 1, no flag |
| `preflight` | `preflight.qps` | `preflight.burst` | `200` | `400` | `preflight.concurrentReconciles` |
| `incident` | `incident.qps` | `incident.burst` | `200` | `400` | `incident.concurrentReconciles` |

The values are under `controllerManager`. The shared client serves the informers, the leader election and the token
requests. The passes of the lifecycle controller are not safe at the same time. Thus it has no flag of concurrent
passes.

### API Priority and Fairness

```yaml
controllerManager:
  flowControl:
    enabled: true
    nominalConcurrencyShares: 30
    lendablePercent: 50
```

The chart creates one `PriorityLevelConfiguration` and one `FlowSchema` for the ServiceAccounts of the release. The
`FlowSchema` gives each ServiceAccount a flow of its own. Thus a burst of one controller does not slow the other
controllers. A second `FlowSchema` sends the lease requests of the leader election to the built-in priority level
`leader-election`. 30 of the 245 shares of the built-in levels give about 11% of the seats of each API server.

### Resources and Vertical Scaling

```yaml
controllerManager:
  resources:
    requests:
      cpu: 100m
      memory: 512Mi
    limits:
      memory: 768Mi
  verticalPodAutoscaler:
    enabled: true
    maxAllowed:
      cpu: "1"
      memory: 4Gi
```

The default resources serve 10,000 nodes. For each 1,000 more nodes, add 32Mi to the memory request. Also add 48Mi to
the memory limit.

When the cluster serves the API `autoscaling.k8s.io/v1` `VerticalPodAutoscaler`, the chart creates one for the
controller-manager. A resize in place keeps the process and its lease. A resize by eviction restarts the pod.

### Serving

```yaml
controllerManager:
  metricsPort: 8443
  healthPort: 8081
  logLevel: 2
```

| Value | Flag | Description |
| --- | --- | --- |
| `metricsPort` | `--metrics-bind-address` | The port of the metrics endpoint, with HTTPS. |
| | `--metrics-secure` | Serve the metrics over HTTPS, with authentication and authorization. The default is `true`. |
| `healthPort` | `--health-probe-bind-address` | The port of `/healthz` and `/readyz`. |
| `logLevel` | `--v` | The log verbosity. At 2, each controller logs each object that it reconciles. |

The metrics endpoint has a self-signed certificate. A request needs a token with the right to get the non-resource URL
`/metrics`.

### Other Flags

| Flag | Chart | Description |
| --- | --- | --- |
| `--incidents-from-apiserver` | Set in a database mode | Read and write the `Incident`s in the API group of the apiserver. |
| `--service-account-namespace` | The namespace of the pod | The namespace of the ServiceAccounts of the controllers. |
| `--validation-test-dirs` | From `validationTests.configMaps` | The folders of the `ValidationTest`s. |
| `--tracing-config-file` | From `tracing` | The `TracingConfiguration` of the traces. |
| `--kubeconfig` | None | The kubeconfig file. With no path, the in-cluster configuration. |

### Controller Flags

The flags of each controller are on the pages of the controllers:

- Quarantine: [Quarantine Configuration](quarantine.md#flags).
- Drain: [Drain Configuration](drainer.md#flags).
- Log collection: [Log Collection](../log-collection.md#configuration).
- Remediation: [Remediation Configuration](remediation.md#flags).
- Lifecycle: [Lifecycle Configuration](lifecycle.md#flags).
- Preflight: [Preflight Configuration](preflight.md#flags).
- Incident controller: [Incident Controller](../incident-controller.md#configuration).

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
