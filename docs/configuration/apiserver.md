# Apiserver Configuration

## Overview

The apiserver serves the incident gRPC API, the preflight webhook and, in a database mode, the API of the `Incident`s.
This document describes its chart values and its flags. See [The apiserver](../apiserver.md) for how it works.

## Configuration Reference

### Replicas and Resources

The chart runs the apiserver as a Deployment with a `HorizontalPodAutoscaler`, a `PodDisruptionBudget` and a spread
across the nodes:

```yaml
apiserver:
  replicas: 2
  autoscaling:
    enabled: true
    minReplicas: 2
    maxReplicas: 10
    targetCPUUtilizationPercentage: 70
  podDisruptionBudget:
    enabled: true
    maxUnavailable: 1
  topologySpread:
    enabled: true
  resources:
    requests:
      cpu: "1"
      memory: 5G
    limits:
      memory: 24G
```

The default resources of each replica serve 100,000 nodes with 4 replicas. With `autoscaling.enabled`, the Deployment
has no `replicas` field.

### Ports and Shutdown

```yaml
apiserver:
  port: 10250
  grpcPort: 50051
  shutdownDelaySeconds: 10
```

| Value | Description |
| --- | --- |
| `port` | The secure port: the API, the preflight webhook, `/metrics` and the health checks. Some managed clusters let the control plane reach a pod only on the ports 443 and 10250. |
| `grpcPort` | The port of the incident gRPC API, on the container and on the Service. |
| `shutdownDelaySeconds` | The seconds that the apiserver continues to serve after SIGTERM, while its `/readyz` fails. |

### Incident gRPC API

```yaml
apiserver:
  grpc:
    tokenAudience: incident-service.accelerator-health.node.x-k8s.io
    authReviewQPS: 7000
    authReviewBurst: 14000
    maxCallsInFlight: 500
```

| Value | Flag | Default | Description |
| --- | --- | --- | --- |
| `grpc.tokenAudience` | `--grpc-token-audience` | `incident-service.accelerator-health.node.x-k8s.io` | The audience of the tokens of the callers. |
| `grpc.authReviewQPS` | `--grpc-auth-review-qps` | `7000` | The QPS of the client of the `TokenReview`s and the `SubjectAccessReview`s. |
| `grpc.authReviewBurst` | `--grpc-auth-review-burst` | `14000` | The burst of that client. |
| `grpc.maxCallsInFlight` | `--grpc-max-calls-in-flight` | `500` | The most calls that a replica runs at one time. |
| The namespace of the release | `--grpc-authorization-namespace` | | The namespace of the `Role`s and the `RoleBinding`s of the callers. |
| | `--grpc-token-cache-size` | `16384` | The number of `TokenReview` results that the apiserver keeps. |
| | `--grpc-max-connection-age` | `10m0s` | The longest age of a gRPC connection. |
| | `--grpc-max-connection-idle` | `30s` | The longest idle time of a gRPC connection. |
| | `--grpc-read-buffer-bytes` | `0` | The read buffer of each connection. 0 is no read buffer. |
| | `--grpc-write-buffer-bytes` | `8192` | The write buffer of each connection. |
| | `--grpc-bind-address` | `0.0.0.0` | The IP address of the gRPC API. |

The apiserver keeps an accepted token and an allowed answer for 2 minutes. It keeps a denial for 30 seconds.

### Rate Limits

```yaml
apiserver:
  grpc:
    primaryRateLimit:
      enabled: true
      perMinute: 2
      burst: 2
      infoPerMinute: 4
      infoBurst: 4
    secondaryRateLimit:
      enabled: true
      changes: 2
      window: 5m
```

| Value | Flag | Description |
| --- | --- | --- |
| `primaryRateLimit.enabled` | `--grpc-primary-rate-limit-enabled` | Turn on the primary rate limit, with both tiers. |
| `primaryRateLimit.perMinute` | `--grpc-primary-rate-limit-per-minute` | The requests of each node in a minute. |
| `primaryRateLimit.burst` | `--grpc-primary-rate-limit-burst` | The burst of the requests of each node. |
| `primaryRateLimit.infoPerMinute` | `--grpc-primary-rate-limit-info-per-minute` | The requests of each node in a minute with only `INFO` incidents. |
| `primaryRateLimit.infoBurst` | `--grpc-primary-rate-limit-info-burst` | The burst of these requests. |
| `secondaryRateLimit.enabled` | `--grpc-secondary-rate-limit-enabled` | Turn on the secondary rate limit. |
| `secondaryRateLimit.changes` | `--grpc-secondary-rate-limit-changes` | The state changes of each impact in the window. |
| `secondaryRateLimit.window` | `--grpc-secondary-rate-limit-window` | The window of the secondary rate limit. |

Each replica keeps its own limits. With more replicas, a node can send more requests in all.

### Kubernetes Client

```yaml
apiserver:
  kubeAPIQPS: 2100
  kubeAPIBurst: 4200
```

The QPS and the burst of the client of the incident service to the kube-apiserver, the flags `--kube-api-qps` and
`--kube-api-burst`. The default gives about 500 changes of `Incident`s a second, at 4 calls each.

### History

```yaml
apiserver:
  history:
    enabled: false
    maxWatches: 10
```

With `history.enabled` (`--history-enabled`), the apiserver creates an `IncidentReport` for each incident of each call.
In the CRD mode, the chart then installs the CRD of the `IncidentReport`s. See [History](../apiserver.md#history).

In a database mode, each replica serves at most `history.maxWatches` (`--history-max-watches`) watches of the
`IncidentReport`s at one time. Each watch holds a connection to the database. Over the limit, a watch gets
`429 TooManyRequests` with a `Retry-After` of 1 second.

### Override Rules

The override rules change the status or the recovery ladder of an incident before the write. The chart writes them to
the `OverrideConfiguration` of the ConfigMap `apiserver-override-rules`, the flag `--override-config`:

```yaml
apiserver:
  overrideRules:
  - name: suppress-xid-109
    when: "report.reason == 'SysLogsXIDError' && 'xid' in report.measurements && report.measurements.xid.value == '109'"
    override:
      status: INFO
```

| Field | Description |
| --- | --- |
| `name` | The name of the rule in the logs, the metrics and the annotation of the report: at most 63 lowercase letters, digits and dashes. |
| `when` | A CEL expression that returns a bool, on the variable `report`. |
| `override.status` | The status that the rule sets: `CRITICAL`, `WARNING`, `INFO` or `RESOLVED`. |
| `override.recoveryLadder` | The recovery ladder that the rule sets: 1 to 16 steps, each with the scope `DEVICE` or `NODE` and an action. |

The variable `report` has the fields of the spec of an `IncidentReport`:

| Field | Type | Description |
| --- | --- | --- |
| `report.node` | string | The node of the call. |
| `report.agent` | string | The agent of the call, as `namespace/name`. |
| `report.reason` | string | The reason of the incident. |
| `report.status` | string | The status of the incident. |
| `report.dryRun` | bool | True for a dry run. |
| `report.impacts` | list | The impacts, each with `scope`, `componentKind`, `id`, `name` and `label`. |
| `report.recoveryLadder` | list | The steps, each with `scope` and `action`. |
| `report.measurements` | map | The measurements, as the JSON form of a `google.protobuf.Any`. |
| `report.validationTests` | list | The names of the tests. |

The apiserver reads the file at its start. These errors stop the start:

| Error | What to do |
| --- | --- |
| `spec.rules has no rule` | Give at least one rule, or set no `overrideRules`. |
| `two rules have the name` | Give each rule a name of its own. |
| `the override sets no field` | Set the status, the `recoveryLadder`, or both. |
| `the recoveryLadder has no step` | Give at least one step, or no `recoveryLadder`. |
| `it returns ..., not a bool` | Make the expression return a bool: compare a field, such as `report.dryRun == true`. |

The file has at most 16 rules. A field that the API does not have, and a rule that does not compile, also stop the
start.

### Preflight Webhook

| Value | Flag | Description |
| --- | --- | --- |
| The ConfigMap `preflight-webhook` | `--preflight-webhook-template` | The entry template of the webhook: a `MutatingWebhookConfiguration` with one webhook. |
| `nodeAgent.incidentRelay.hostDir` | `--incident-relay-socket` | The unix socket of the relay of the node-agent, which each check gets. |
| `validationTests.configMaps` | `--validation-test-dirs` | The folders of the `ValidationTest`s. |

`Preflight` rules need the entry template and its CA bundle: the chart sets both. See
[Preflight Configuration](preflight.md).

### The Incident Controller Account

The chart sets `--incident-controller-service-account` to the service account of the incident controller, as
`<namespace>:<name>`. The apiserver lets this account resolve impacts and add copies. See
[The Other Writer of the Spec](../incident-controller.md#the-other-writer-of-the-spec).

### TLS

```yaml
apiserver:
  tls:
    secretName: apiserver-tls
    caBundle: |
      -----BEGIN CERTIFICATE-----
      ...
      -----END CERTIFICATE-----
```

The apiserver serves the certificate of the Secret on each port, with the flags `--tls-cert-file` and
`--tls-private-key-file`. It loads the files again when they change.

### Audit

See [Audit Logs](../audit-logging.md#configuration).

### Database Modes

See [MongoDB Store](mongodb-store.md) and [PostgreSQL Store](postgresql-store.md).

### Logs

```yaml
apiserver:
  logLevel: 2
```

At the level 2, the apiserver logs each write of an `Incident` and each gRPC call. At the level 4, it also logs the
authentication of each call, each `SubjectAccessReview` and each `IncidentReport`.

### Cache Check

```yaml
apiserver:
  panicOnCacheInconsistency: false
```

With `true`, the apiserver stops when its watch cache of the `Incident`s does not agree with the database. The
end-to-end tests use it. In a database mode, the check always runs. The metric
`apiserver_storage_consistency_checks_total` counts its results.
