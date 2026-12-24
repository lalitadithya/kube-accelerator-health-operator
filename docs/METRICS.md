# Metrics

This document lists the Prometheus metrics of the pipeline. Use them to build dashboards and alerts.

Each metric of the pipeline starts with `accelerator_health_`. The binaries also serve the standard metrics of their
libraries: gRPC, controller-runtime, client-go and the generic API server of Kubernetes.

## Apiserver

The apiserver serves its metrics at `/metrics` on its secure port, `10250`.

### Incident gRPC API

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_grpc_auth_decisions_total` | Counter | `subresource` | The calls that the authorization allowed, by the subresource that allows them: `self-info`, `self-all` or `any-all`. |
| `accelerator_health_grpc_auth_refusals_total` | Counter | `code` | The calls that the authentication or the authorization refused, by gRPC code. |
| `accelerator_health_grpc_token_cache_requests_total` | Counter | `result` | The reads of the cache of the token results, by result: `hit` or `miss`. |
| `accelerator_health_grpc_validation_refusals_total` | Counter | `code` | The calls that the validation refused: `InvalidArgument`, `Unimplemented` or `PermissionDenied`. |
| `accelerator_health_grpc_rate_limit_refusals_total` | Counter | `limit`, `tier` | The calls that a limit refused, by limit: `primary`, `secondary` or `inflight`. The tier of the primary limit is `critical` or `info`. |
| `accelerator_health_grpc_rate_limit_buckets` | Gauge | `limit`, `tier` | The token buckets of the rate limits in memory: one for each node or impact with a recent request. |
| `accelerator_health_grpc_rate_limit_enabled` | Gauge | `limit` | 1 when the limit is on, and 0 when it is off. |
| `accelerator_health_grpc_open_connections` | Gauge | | The open connections of the gRPC server. |
| `grpc_server_handled_total` | Counter | `grpc_type`, `grpc_service`, `grpc_method`, `grpc_code` | The calls that ended, by gRPC code. |
| `grpc_server_handling_seconds` | Histogram | `grpc_type`, `grpc_service`, `grpc_method` | The duration of the calls. The buckets start at 0.5 ms. |

### Incident Service

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_incident_service_incidents_received_total` | Counter | | The incidents of the valid calls. |
| `accelerator_health_incident_service_incident_writes_total` | Counter | `result` | The writes of the `Incident` of a call: `created`, `updated`, `unchanged`, `no_node`, `earlier_node`, `deleted`, `invalid` or `error`. |
| `accelerator_health_incident_service_impact_changes_total` | Counter | | The impacts whose state a write changed: an impact that opened, or that resolved. |
| `accelerator_health_incident_service_lost_reports_total` | Counter | `reason` | The `IncidentReport`s that the history did not create: `cancelled` or `failed`. |
| `accelerator_health_incident_service_overrides_applied_total` | Counter | `rule`, `field` | The fields that the override rules changed, by rule and field: `status` or `recoveryLadder`. |
| `accelerator_health_incident_service_override_evaluation_errors_total` | Counter | | The evaluations of the override rules that failed. Each fails its call. |

### Storage

The storage metrics have values only in a database mode.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_storage_request_duration_seconds` | Histogram | `resource`, `operation` | The duration of the requests of the storage: `get`, `range`, `revision` or `write`. |
| `accelerator_health_storage_request_errors_total` | Counter | `resource`, `operation`, `error` | The failed requests: `conflict`, `too_old`, `future_revision` or `other`. |
| `accelerator_health_storage_write_lock_wait_seconds` | Histogram | `resource` | The wait of a write for the lock that orders the writes of its resource. |
| `accelerator_health_storage_revision` | Gauge | `resource` | The last revision that the storage wrote or read. |
| `accelerator_health_storage_watch_ends_total` | Counter | `resource`, `reason` | The watches of the database that ended with an error. The watch cache, or the client of a watch of the reports, then lists again. |
| `accelerator_health_storage_watch_proof_time_seconds` | Gauge | `resource` | The Unix time of the last proof that a watch was caught up, or 0 before the first proof. For `incidentreports`, the last proof of any watch of a client. |

The reasons of `accelerator_health_storage_watch_ends_total`:

| Mode | Reasons |
| --- | --- |
| MongoDB | `too_old`, `open_failed`, `closed_cursor`, `new_cursor`, `stream_error` |
| PostgreSQL | `too_old`, `open_failed`, `connection_lost`, `read_failed` |

The generic API server counts the watches of the `IncidentReport`s. The gauge
`apiserver_longrunning_requests{resource="incidentreports",verb="WATCH"}` holds the open watches of a replica. The
counter `apiserver_request_total{resource="incidentreports",verb="WATCH",code="429"}` counts the watches over the
limit `apiserver.history.maxWatches`.

### MongoDB

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_mongodb_transaction_retries_total` | Counter | `resource` | The runs of the transaction of a write after the first one, such as after a write conflict. |
| `accelerator_health_mongodb_slot_record_failures_total` | Counter | `resource` | The failed records of the cluster times of revisions. A timer tries again. |
| `accelerator_health_mongodb_too_old_total` | Counter | `resource`, `reason` | The reads and watches that are too old: `no_slot`, `snapshot_window` or `no_cluster_time`. |
| `accelerator_health_mongodb_command_duration_seconds` | Histogram | `command` | The duration of the commands of the MongoDB client. |
| `accelerator_health_mongodb_command_failures_total` | Counter | `command`, `code` | The failed commands, by command and error code. |
| `accelerator_health_mongodb_pool_checked_out_connections` | Gauge | | The connections of the pool that are in use. |
| `accelerator_health_mongodb_pool_checkout_duration_seconds` | Histogram | | The time to get a connection of the pool. |
| `accelerator_health_mongodb_pool_checkout_failures_total` | Counter | `reason` | The connections that the pool did not give, by reason. |

### PostgreSQL

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_postgresql_retention_failures_total` | Counter | `resource` | The failed deletes of the expired events of the watches. A timer tries again. |

## Controller-manager

The controller-manager serves its metrics over HTTPS on the port `8443`, named `https-metrics`. Only the leader runs the
controllers, so only the leader has the values of the controller metrics.

### Stages

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_stage_transitions_total` | Counter | `stage`, `condition`, `status`, `reason` | The changes of the condition of a stage, by stage, condition, status and reason. |
| `accelerator_health_incident_recovery_duration_seconds` | Histogram | | The time from the creation of an `Incident` to the release of its node. |
| `accelerator_health_rule_set_errors_total` | Counter | `rule_set` | The evaluations of a rule that failed, by rule. The apiserver also serves it. |

The `stage` label has the values `quarantine`, `drainer`, `logcollector` and `remediation`.

### Quarantine

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_quarantine_node_writes_total` | Counter | | The patches of a `Node` that add or lift parts of a quarantine. |
| `accelerator_health_quarantine_repairs_total` | Counter | | The passes that applied a quarantine again after someone removed a part of it. |
| `accelerator_health_quarantine_breaker_state` | Gauge | `policy`, `breaker`, `state` | 1 for the state of a circuit breaker, and 0 for its other state: `CLOSED` or `TRIPPED`. |
| `accelerator_health_quarantine_breaker_utilization` | Gauge | `policy`, `breaker` | The cordons of the window of a breaker divided by its threshold, at the last check. |
| `accelerator_health_quarantine_breaker_threshold_nodes` | Gauge | `policy`, `breaker` | The threshold of a breaker in nodes, at the last check. |
| `accelerator_health_quarantine_breaker_check_duration_seconds` | Histogram | `policy`, `breaker` | The duration of a check of a breaker that is not `TRIPPED`. |

### Drain

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_drainer_pod_evictions_total` | Counter | `result` | The eviction requests, by result: `evicted`, `pdb_blocked`, `not_found` or `error`. |
| `accelerator_health_drainer_pod_force_deletions_total` | Counter | `namespace` | The pods that the drain deleted with force, by namespace. |

### Remediation

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_remediation_requests_total` | Counter | `action`, `result` | The `RemediationRequest`s that ended, by action and result: `Succeeded`, `Failed` or `Refused`. |

The watch of the leader counts each end once. An end at a change of the leader can stay uncounted.

### Incident Controller

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_ttl_incident_deletions_total` | Counter | | The `Incident`s that a TTL rule deleted. |
| `accelerator_health_incident_drain_start_time_seconds` | Gauge | `node` | The Unix time of the last transition of `Drained` of the node, while its drain runs. |
| `accelerator_health_incident_open_failure_start_time_seconds` | Gauge | `node` | The Unix time of the creation of the `Incident` of the node, while it has an open entry. |

### Lifecycle

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_validation_requests_total` | Counter | | The `ValidationRequest`s that the lifecycle controller started. |
| `accelerator_health_validation_requests_completed_total` | Counter | `phase` | The `ValidationRequest`s that ended, by phase: `Succeeded` or `Failed`. |
| `accelerator_health_validation_requests_duration_seconds` | Histogram | `phase` | The time from the start of a `ValidationRequest` to its end, by phase. |
| `accelerator_health_new_node_batches_total` | Counter | `result` | The tries to end a batch of new nodes with a `ValidationRequest`: `success` or `failure`. |
| `accelerator_health_new_node_batch_size` | Histogram | | The number of nodes of the `ValidationRequest` of each batch of new nodes. |

## Node-agent

The node-agent serves its metrics over HTTP on the port `2112`, named `metrics`.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_pod_device_mapper_read_failures_total` | Counter | | The failed reads of the kubelet and of the `ResourceSlice`s of the node. |
| `accelerator_health_pod_device_mapper_last_read_success_time_seconds` | Gauge | | The Unix time of the last read of the kubelet that succeeded, or 0 before the first one. |

## Common Metrics

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_build_info` | Gauge | `version`, `commit` | The build of the binary, with the value 1. Each binary serves it. |
| `controller_runtime_reconcile_total` | Counter | `controller`, `result` | The passes of each controller. |
| `controller_runtime_reconcile_errors_total` | Counter | `controller` | The failed passes of each controller. |
| `workqueue_depth` | Gauge | `name`, `controller`, `priority` | The items in the queue of each controller. |
| `leader_election_master_status` | Gauge | `name` | 1 on the leader of the controller-manager. |
| `rest_client_rate_limiter_duration_seconds` | Histogram | `verb`, `host` | The wait of the requests in the client rate limiter. |

## Alerts

With `metrics.prometheusRule.enabled`, the chart creates a `PrometheusRule` with these alerts:

| Alert | Severity | Fires when |
| --- | --- | --- |
| `AcceleratorHealthCircuitBreakerTripped` | `critical` | A circuit breaker of the quarantine stage is `TRIPPED`. |
| `AcceleratorHealthDrainTooLong` | `warning` | A drain waits for its pods for more than two hours. |
| `AcceleratorHealthOpenFailureOld` | `warning` | A failure of a node stays open for more than one day. |
| `AcceleratorHealthCredentialAbuseSuspected` | `warning` | The gRPC API refuses the credentials of callers for 10 minutes. |
| `AcceleratorHealthNoLeader` | `critical` | No replica of the controller-manager holds the lease for 5 minutes. |
| `AcceleratorHealthReconcileErrors` | `warning` | The passes of a controller fail for 15 minutes. |
| `AcceleratorHealthWorkqueueBacklog` | `warning` | The queue of a controller holds more than 500 items for 15 minutes. |
| `AcceleratorHealthClientThrottled` | `warning` | The client rate limiter delays 1% of the requests by more than 1 second. |
| `AcceleratorHealthIncidentWriteFailures` | `warning` | The incident service fails to write `Incident`s. |
| `AcceleratorHealthReportsLost` | `info` | The history lost `IncidentReport`s in 10 minutes. |
| `AcceleratorHealthAPIServiceUnavailable` | `critical` | The kube-apiserver marks the `APIService` of the `Incident`s unavailable for 5 minutes. Database modes only. |
| `AcceleratorHealthCacheInconsistent` | `critical` | A consistency check of the watch cache of the apiserver failed. Database modes only. |
| `AcceleratorHealthWatchBehind` | `warning` | The watch of the `Incident`s in the database is not caught up. Database modes only. |
| `AcceleratorHealthWatchLagUnknown` | `warning` | The watch of the `Incident`s in the database has no known lag. Database modes only. |

## Metrics Configuration

### Scrape the Metrics

The apiserver and the controller-manager serve their metrics over HTTPS. A scrape needs a token with the right to get
the non-resource URL `/metrics`. The chart has the `ClusterRole` `<namespace>-metrics-reader` with this right:

```yaml
metrics:
  podMonitor:
    enabled: true
    interval: 30s
  prometheusRule:
    enabled: true
  reader:
    serviceAccount:
      name: prometheus-k8s
      namespace: monitoring
```

With `metrics.podMonitor.enabled`, the chart creates a `PodMonitor` of the Prometheus Operator. It also creates the
service account `metrics-reader` and a token Secret for the scrapes. The value `metrics.reader.serviceAccount` binds
another service account to the `ClusterRole`, such as the account of your Prometheus.

The node-agent serves its metrics over HTTP, with no token. A `TokenReview` for each scrape of each node gives too much
load to the API server.

### Network Access

The `NetworkPolicy` of the chart lets each source call the secure port of the apiserver. A Prometheus in another
namespace needs a `NetworkPolicy` for the port `https-metrics` of the controller-manager. It also needs one for the
port `metrics` of the node-agent. See [Authentication](configuration/authentication.md#network-policy).

## Example Queries

```promql
# The nodes with an open failure, oldest first
sort(accelerator_health_incident_open_failure_start_time_seconds)

# The rate of the changes of a stage condition to Failed
sum by (stage, reason) (rate(accelerator_health_stage_transitions_total{reason="Failed"}[1h]))

# The share of RemediationRequests that fail, by action
sum by (action) (rate(accelerator_health_remediation_requests_total{result!="Succeeded"}[1d]))
  / sum by (action) (rate(accelerator_health_remediation_requests_total[1d]))

# The calls that the rate limits refuse
sum by (limit, tier) (rate(accelerator_health_grpc_rate_limit_refusals_total[5m]))
```
