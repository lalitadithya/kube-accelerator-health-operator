# Apiserver Configuration

## Overview

The apiserver serves the incident gRPC API, the preflight webhook and, with a database, the API of the resources in it.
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
    maxReplicas: 4
    targetCPUUtilizationPercentage: 70
  podDisruptionBudget:
    enabled: true
    maxUnavailable: 1
  topologySpread:
    enabled: true
  resources:
    requests:
      cpu: "1"
      memory: 2G
    limits:
      cpu: "6"
      memory: 16G
  audit:
    initContainerResources:
      requests:
        cpu: 10m
        memory: 16Mi
      limits:
        cpu: 20m
        memory: 32Mi
```

The default resources are for a cluster of 50,000 nodes, with an active `Incident` on 9% of the nodes. The 9% is an
input of the size only: a rule has no circuit breaker by default, so nothing keeps the quarantines below it. Set
`maxQuarantined` or `maxQuarantinedInWindow` in the circuit breaker of each rule that quarantines nodes. See
[Circuit Breakers](../circuit-breaker.md). The `HorizontalPodAutoscaler` adds replicas at 70% of the CPU request, up to
4 replicas for 100,000 nodes. With `autoscaling.enabled`, the Deployment has no `replicas` field.

The CPU limit of 6 cores is six times the request. The `HorizontalPodAutoscaler` uses the request, and the limit lets
each replica take more CPU in a burst of writes.

A measurement compared the limits of 2 and 4 cores in the MongoDB mode with no lock. With 4 cores, the highest steady
rate rose from 1,000 to 1,400 `Report` calls a second. At 1,000 calls a second, the p99 of a call fell from 1.6 s to
0.34 s. At 1,600 calls a second, each replica used 2.5 to 2.9 cores on average.

In the final measurement, the limit of 4 cores bound the MongoDB mode at 2,000 calls a second: the 4 replicas used
13.4 to 13.8 of their 16 cores. With 6 cores a pod, 2,000 calls use about 15 of 24 cores, by an estimate.

The limit of 4 replicas comes from the database modes. Each replica writes the same revision counter of the database,
so more replicas wait for each other. In a measurement, 10 replicas wrote fewer changes a second than 4 replicas.

A later measurement with 4 replicas found these highest steady rates, in `Report` calls a second. Each call changed one
`Incident`. The history was on, so each call also created one `IncidentReport`:

- At a CPU limit of 2 cores: 1,000 in the MongoDB mode, with the lock of the groups and with no lock, and 1,000 in the
  PostgreSQL mode.
- At a CPU limit of 4 cores, with a cache of 8 GB in each MongoDB member: 1,600 in the MongoDB mode with the lock, and
  1,400 with no lock.
- At a CPU limit of 4 cores: 800 in the CRD mode, with one etcd member. The compactions of etcd set this limit.

The test ran on one host. One disk kept the data of all the members of the database, and this shared disk bounds the
rates of the database modes. With a disk for each member, the rates can be higher.

The `HorizontalPodAutoscaler` reads the CPU use from the resource metrics API `metrics.k8s.io`, such as from the
metrics-server. With no such API, the apiserver keeps `autoscaling.minReplicas` replicas, and the chart notes tell
it. Install the metrics-server, or set `autoscaling.enabled` to `false` and set `replicas`.

Each container of the chart has a CPU limit and a memory limit. When the size of a limit is not known, the limit is
two times the request. The init container `audit-dir` gives the folder of the audit files to the user of the
apiserver.

### Ports and Shutdown

```yaml
apiserver:
  port: 10250
  grpcPort: 50051
  startupSeconds: 300
  shutdownDelaySeconds: 10
```

| Value | Description |
| --- | --- |
| `port` | The secure port: the API, the preflight webhook, `/metrics` and the health checks. Some managed clusters let the control plane reach a pod only on the ports 443 and 10250. |
| `grpcPort` | The port of the incident gRPC API, on the container and on the Service. |
| `startupSeconds` | The most seconds that the start of a pod can take before `/livez` passes. PostgreSQL adds `postgresql.startTimeoutSeconds`. |
| `shutdownDelaySeconds` | The seconds that the generic API continues to serve after SIGTERM, while its `/readyz` fails. The gRPC server refuses new calls from the SIGTERM on. |

With a database, its writes commit during the shutdown delay. After it, each write that waits, and each new write,
gets `503 Service Unavailable` with `Retry-After: 1`, and the client sends it again.

The startup probe checks `/livez` each 10 seconds. A slow list of the policies or a slow database can slow the start.
The liveness probe starts only after the start, so a slow start does not restart the pod.

### Spread of the Requests

```yaml
apiserver:
  goawayChance: 0.01
```

| Value | Flag | Default | Description |
| --- | --- | --- | --- |
| `goawayChance` | `--goaway-chance` | `0` | The fraction of the HTTP/2 requests of the secure port that get a GOAWAY, from 0 to 0.02. The chart sets `0.01`. |

In the database mode, the controller-manager sends the `Incident` requests of all the controllers to the Service
`apiserver`. They go over few HTTP/2 connections, often one, to one replica. That replica then sends all the
`SubjectAccessReview`s, and its client of these reviews has a fixed rate of 200 a second. A GOAWAY closes the connection
after the requests in flight. The controller-manager then connects again, and the new connection can go to another
replica. The kube-apiserver sends the requests of the users in the same way.

In a measurement with 4 replicas, the value `0.01` spread the requests over all the replicas. At 20 new `Incident`s a
second, the pipeline then completed 29% more `Incident`s a second. Kubernetes recommends `0.001` as a start, and
`0.02` at most. With one replica, set `0`.

### Requests in Flight

```yaml
apiserver:
  maxMutatingRequestsInFlight: 400
```

| Value | Flag | Default | Description |
| --- | --- | --- | --- |
| `maxMutatingRequestsInFlight` | `--max-mutating-requests-inflight` | `200` | The most write requests that a replica serves at one time on the secure port. 0 sets no limit. The chart sets `400`. |

A write request is each request other than a get, a list or a watch. Examples are a write of an `Incident` or of an
`IncidentReport` of the database, and a call of a webhook. Over the limit, a replica answers `429 TooManyRequests`, and
the client sends the request again after a wait. The counter `apiserver_request_total` counts these answers with the
code `429`. The gauge `apiserver_current_inflight_requests{request_kind="mutating"}` gives the highest number of write
requests of the last second.

In the database mode, the controllers send their requests of the `Incident`s straight to the apiserver. Thus this limit
applies to them, not the API Priority and Fairness of the kube-apiserver. See
[The Direct Path of the Controllers](../apiserver.md#the-direct-path-of-the-controllers).

The chart runs 64 reconciles at the same time for each of the five controllers of the `Incident`s. A measurement in the
MongoDB mode used these reconciles. Each replica reached the limit of 200, and answered `429` 2,466 to 4,108 times in a
series. With 400, no replica answered `429`. In the database mode, when you raise the reconciles of the controllers,
raise this value too. See [Kubernetes Clients](controller-manager.md#kubernetes-clients).

### Incident gRPC API

```yaml
apiserver:
  grpc:
    tokenAudience: incident-service.accelerator-health.node.x-k8s.io
    authReviewQPS: 7000
    authReviewBurst: 14000
    tokenCacheSize: 65536
    maxCallsInFlight: 500
    maxConnectionAge: 10m
    maxConnectionAgeGrace: 30s
    connectionTimeout: 10s
    maxConcurrentStreams: 100
    maxHeaderListBytes: 16384
    keepalive:
      minTime: 5m
      permitWithoutStream: false
```

| Value | Flag | Default | Description |
| --- | --- | --- | --- |
| `grpc.tokenAudience` | `--grpc-token-audience` | `incident-service.accelerator-health.node.x-k8s.io` | The audience of the tokens of the callers. |
| `grpc.authReviewQPS` | `--grpc-auth-review-qps` | `7000` | The QPS of the client of the `TokenReview`s and the `SubjectAccessReview`s. |
| `grpc.authReviewBurst` | `--grpc-auth-review-burst` | `14000` | The burst of that client. |
| `grpc.tokenCacheSize` | `--grpc-token-cache-size` | `16384` | The number of the accepted tokens that a replica keeps. The chart sets `65536`: 50,000 nodes on 2 replicas, with 2 tokens on each node. |
| `grpc.maxCallsInFlight` | `--grpc-max-calls-in-flight` | `500` | The most calls that a replica runs at one time. |
| `grpc.maxConnectionAge` | `--grpc-max-connection-age` | `10m0s` | The longest age of a gRPC connection. |
| `grpc.maxConnectionAgeGrace` | `--grpc-max-connection-age-grace` | `30s` | The time after the longest age that the calls of a connection have to end. |
| `grpc.connectionTimeout` | `--grpc-connection-timeout` | `10s` | The longest time of the TLS handshake and the HTTP/2 setup of a new connection. |
| `grpc.maxConcurrentStreams` | `--grpc-max-concurrent-streams` | `100` | The most calls of one connection at one time. |
| `grpc.maxHeaderListBytes` | `--grpc-max-header-list-bytes` | `16384` | The most bytes of the headers of a call. |
| `grpc.keepalive.minTime` | `--grpc-keepalive-min-time` | `5m0s` | The shortest time between two pings of a client. |
| `grpc.keepalive.permitWithoutStream` | `--grpc-keepalive-permit-without-stream` | `false` | Let a client ping a connection with no call. |
| The namespace of the release | `--grpc-authorization-namespace` | | The namespace of the `Role`s and the `RoleBinding`s of the callers. |
| | `--grpc-max-connection-idle` | `30s` | The longest idle time of a gRPC connection. |
| | `--grpc-read-buffer-bytes` | `0` | The read buffer of each connection. 0 is no read buffer. |
| | `--grpc-write-buffer-bytes` | `8192` | The write buffer of each connection. |
| | `--grpc-bind-address` | `0.0.0.0` | The IP address of the gRPC API. |

The apiserver keeps an accepted token and an allowed answer for 2 minutes. It keeps a denial for 30 seconds.

#### Limits of the Connections

A call takes a slot of `grpc.maxCallsInFlight` when its headers arrive, before its authentication. It keeps the slot
until its stream ends. Thus a client with access to the gRPC port, also with no token, can hold slots with calls that
do not end. These options bound such a client:

- `grpc.maxConcurrentStreams` bounds the slots of one connection. A client needs 5 connections for the 500 slots of a
  replica.
- `grpc.maxConnectionAge` and `grpc.maxConnectionAgeGrace` bound the time that a connection keeps its slots: 10
  minutes and 30 seconds by default. Then the apiserver closes the connection, also with calls that run.
- `grpc.connectionTimeout` bounds a connection that does not end its TLS handshake.
- `grpc.maxHeaderListBytes` bounds the memory of the headers of a call.
- `grpc.keepalive.minTime` closes the connection of a client that sends pings too often.

The apiserver has no share of the slots for each source address, and no deadline for the body of a call. Thus a client
with many connections can still hold all the slots of a replica until its connections reach their age. The
`NetworkPolicy` of the chart lets only the pods of the namespace of the release call the gRPC port. Let in only trusted
callers with the `NetworkPolicy`s that you add.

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
`--kube-api-burst`. In the CRD mode, the default gives about 700 changes of `Incident`s a second, at 3 calls each: the
read of the `Incident`, its apply and the `IncidentReport`. The calls of the resources of the database go to the
apiserver itself.
The `Node`s come from the cache of each replica, with no call for each change.

### Storage of the Incidents

```yaml
apiserver:
  incidents:
    storage: crd
```

| Value | Flag | Default | Description |
| --- | --- | --- | --- |
| `incidents.storage` | `--incidents-storage` | `crd` | Where the `Incident`s live: `crd` for custom resources, or `database` for the database of `mongodb` or `postgresql`. |

See [Storage Modes](../external-datastore.md).

### History

```yaml
apiserver:
  history:
    enabled: false
    storage: ""
    maxWatches: 10
    retention: 168h
```

With `history.enabled` (`--history-enabled`), the apiserver creates an `IncidentReport` for each incident of each call.
`history.storage` (`--history-storage`) places the reports, and the chart needs it with `history.enabled`: `crd` for
custom resources, or `database` for the database of `mongodb` or `postgresql`. For `crd`, the chart installs the CRD of
the `IncidentReport`s, and adds the `incidentreport` controller to the controller-manager. The `Incident`s of a
database need `database`. See [History](../apiserver.md#history).

Keep the history off when the `IncidentReport`s are custom resources, as in the CRD mode. The chart default does. Each
report costs about 3 KB of etcd and 16 to 20 KB of memory of the kube-apiserver. The `incidentreport` controller
deletes each report one hour after its creation. See
[The Cost of Reports as Custom Resources](../apiserver.md#the-cost-of-reports-as-custom-resources).

In the database, each replica serves at most `history.maxWatches` (`--history-max-watches`) watches of the
`IncidentReport`s at one time. Each watch holds a connection to the database. Over the limit, a watch gets
`429 TooManyRequests` with a `Retry-After` of 1 second.

In the database, the storage deletes an `IncidentReport` after `history.retention` (`--history-retention`), one week by
default. The value must be positive. The flag does not apply to custom resources. See
[Retention](../apiserver.md#retention). In one sample of the final measurement, one week of history in MongoDB took
about 0.21 to 0.23 TB of disk for 3 members. Four weeks took 0.85 to 0.93 TB.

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

### The Webhook of the Custom Resources

```yaml
apiserver:
  incidentWebhook:
    enabled: false
```

| Value | Flag | Default | Description |
| --- | --- | --- | --- |
| `incidentWebhook.enabled` | `--incident-webhook-enabled` | `false` | Serve the webhook of the `Incident`s and the `IncidentReport`s that are custom resources. The `Incident`s of a database refuse it. |

With the value on, the chart creates the `ValidatingWebhookConfiguration` `<namespace>-incidents`. It sends the creates
and the spec updates of the `Incident`s to the path `/incidents/validate` of the apiserver. For `history.storage: crd`,
it also sends the creates of the `IncidentReport`s. Its failure policy is `Fail`, and the CA bundle is
`apiserver.tls.caBundle`. The chart gives the apiserver the right to create a `SelfSubjectReview`, which gives the user
of its writes. With the value off, the chart creates neither, and the apiserver serves no webhook. See
[The Webhook of the Custom Resources](../apiserver.md#the-webhook-of-the-custom-resources).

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

### Database

See [Storage Modes](../external-datastore.md), [MongoDB Store](mongodb-store.md) and
[PostgreSQL Store](postgresql-store.md).

### Logs

```yaml
apiserver:
  logLevel: 2
```

At the level 2, the apiserver logs each write of an `Incident` and each gRPC call that fails. At the level 4, it also
logs each gRPC call that succeeds, the authentication of each call, each `SubjectAccessReview` and each
`IncidentReport`. It also logs each incident that the service skips: an `INFO` or a dry run.

### Cache Check

```yaml
apiserver:
  panicOnCacheInconsistency: false
```

With `true`, the apiserver stops when its watch cache of the `Incident`s does not agree with the database. The
end-to-end tests use it. In the database mode, the check always runs. The metric
`apiserver_storage_consistency_checks_total` counts its results.
