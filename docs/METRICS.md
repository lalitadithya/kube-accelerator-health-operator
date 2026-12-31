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
| `accelerator_health_incident_service_incidents_received_total` | Counter | | The incidents of the valid calls, after the override rules. |
| `accelerator_health_incident_service_incident_writes_total` | Counter | `result` | The writes of the `Incident` of a call: `created`, `updated`, `unchanged`, `no_node`, `invalid` or `error`. |
| `accelerator_health_incident_service_impact_changes_total` | Counter | | The impacts whose state a write changed: an impact that became unresolved, or that resolved. |
| `accelerator_health_incident_service_lost_reports_total` | Counter | `reason` | The `IncidentReport`s that the history did not create: `cancelled`, `late` or `failed`. |
| `accelerator_health_incident_service_overrides_applied_total` | Counter | `rule`, `field` | The fields that the override rules changed, by rule and field: `status` or `recoveryLadder`. |
| `accelerator_health_incident_service_override_evaluation_errors_total` | Counter | | The evaluations of the override rules that failed. Each fails its call. |

### Storage

The storage metrics have values only with a database: in the history mode and in the database mode.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_storage_request_duration_seconds` | Histogram | `resource`, `operation` | The duration of the requests of the storage: `get`, `range`, `revision` or `write`. |
| `accelerator_health_storage_request_errors_total` | Counter | `resource`, `operation`, `error` | The failed requests: `conflict`, `too_old`, `future_revision` or `other`. |
| `accelerator_health_storage_group_queue_wait_seconds` | Histogram | `resource` | The wait of a write in the queue of its resource, from its call to the start of its group. |
| `accelerator_health_storage_group_writes` | Histogram | `resource` | The number of the writes of each group, which commit in one transaction. |
| `accelerator_health_storage_groups_total` | Counter | `resource` | The groups of writes that the apiserver wrote, or tried to write. |
| `accelerator_health_storage_group_failures_total` | Counter | `resource` | The groups that failed. Each write of a failed group gets the error. |
| `accelerator_health_storage_revision` | Gauge | `resource` | The last revision that the storage wrote or read. |
| `accelerator_health_storage_watch_ends_total` | Counter | `resource`, `reason` | The watches of the database that ended with an error. The watch cache, or the client of a watch of the reports, then lists again. |
| `accelerator_health_storage_watch_proof_time_seconds` | Gauge | `resource` | The Unix time of the last proof that a watch was caught up, or 0 before the first proof. For `incidentreports`, the last proof of any watch of a client. |
| `accelerator_health_storage_lock_wait_seconds` | Histogram | `resource` | The wait of a group of writes for the lock that orders the groups of all the replicas: the row lock of the revision counter in PostgreSQL, or the lock of its resource in Valkey for MongoDB. |
| `accelerator_health_storage_lock_hold_seconds` | Histogram | `resource` | The time from the take to the release of the lock: the transaction of the group and its majority commit. |
| `accelerator_health_storage_lock_fallbacks_total` | Counter | `resource` | The groups that committed with no lock: Valkey did not answer, or the replica sent no command to Valkey for 1 second after an error. |
| `accelerator_health_storage_lock_release_failures_total` | Counter | `resource` | The releases that Valkey did not answer. Valkey frees the lock at its TTL. |
| `accelerator_health_storage_lock_expired_total` | Counter | `resource` | The holds that the TTL ended before their release: another group could start in the hold. |

A replica commits the writes of a resource that wait in its queue in groups. When the queue wait grows and the
groups have `groupCommit.maxWrites` writes, the database limits the writes. When the groups fail, check the database.

With the lock of the groups of MongoDB, a rise of `accelerator_health_storage_lock_fallbacks_total` shows a
Valkey that does not answer. See [The Lock of the Groups in Valkey](runbooks/valkey-lock.md).

The reasons of `accelerator_health_storage_watch_ends_total`:

| Mode | Reasons |
| --- | --- |
| MongoDB | `too_old`, `open_failed`, `closed_cursor`, `new_cursor`, `stream_error` |
| PostgreSQL | `too_old`, `open_failed`, `connection_lost` |

The generic API server counts the watches of the `IncidentReport`s. The gauge
`apiserver_longrunning_requests{resource="incidentreports",verb="WATCH"}` holds the open watches of a replica. The
counter `apiserver_request_total{resource="incidentreports",verb="WATCH",code="429"}` counts the watches over the
limit `apiserver.history.maxWatches`.

### MongoDB

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_mongodb_transaction_retries_total` | Counter | `resource` | The runs of the transaction of a group of writes after the first one, such as after a write conflict. |
| `accelerator_health_mongodb_slot_record_failures_total` | Counter | `resource` | The failed records of the cluster times of revisions. The recorder tries again after 1 second. |
| `accelerator_health_mongodb_too_old_total` | Counter | `resource`, `reason` | The reads and watches that are too old: `no_slot`, `snapshot_window`, `no_cluster_time` or `inside_group`. |
| `accelerator_health_mongodb_command_duration_seconds` | Histogram | `command` | The duration of the commands of the MongoDB client. |
| `accelerator_health_mongodb_command_failures_total` | Counter | `command`, `code` | The failed commands, by command and error code. |
| `accelerator_health_mongodb_pool_checked_out_connections` | Gauge | | The connections of the pool that are in use. |
| `accelerator_health_mongodb_pool_checkout_duration_seconds` | Histogram | | The time to get a connection of the pool. |
| `accelerator_health_mongodb_pool_checkout_failures_total` | Counter | `reason` | The connections that the pool did not give, by reason. |
| `accelerator_health_mongodb_oldest_entry_age_seconds` | Gauge | `resource` | The age of the oldest `IncidentReport`, from its create, or 0 for none. Each minute. |

### PostgreSQL

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_postgresql_retention_failures_total` | Counter | `resource` | The failed deletes of the expired events of the watches. A timer tries again. |
| `accelerator_health_postgresql_table_size_bytes` | Gauge | `resource`, `table` | The size of the tables `objects` and `events` of each resource, with their indexes and partitions. Each minute. |
| `accelerator_health_postgresql_partitions_created_total` | Counter | `resource` | The weekly partitions of the `IncidentReport`s that the apiserver created. |
| `accelerator_health_postgresql_partitions_dropped_total` | Counter | `resource` | The weekly partitions of the `IncidentReport`s that the apiserver dropped after the retention. |
| `accelerator_health_postgresql_partition_failures_total` | Counter | `resource` | The failed rotations of the weekly partitions. A timer tries again each minute. |
| `accelerator_health_postgresql_partition_misses_total` | Counter | `resource` | The creates of `IncidentReport`s that no weekly partition holds. |
| `accelerator_health_postgresql_oldest_partition_age_seconds` | Gauge | `resource` | The age of the first day of the oldest weekly partition. Each minute. |
| `accelerator_health_postgresql_pool_open_connections` | Gauge | | The open connections of the pool, in use or idle. |
| `accelerator_health_postgresql_pool_in_use_connections` | Gauge | | The connections of the pool that an operation uses. |
| `accelerator_health_postgresql_pool_idle_connections` | Gauge | | The idle connections of the pool. |
| `accelerator_health_postgresql_pool_waits_total` | Counter | | The waits of the operations for a connection of a full pool. |
| `accelerator_health_postgresql_pool_wait_duration_seconds_total` | Counter | | The total time of the waits for a connection of a full pool. |

The pool holds up to `apiserver.postgresql.maxOpenConnections` connections. When `pool_in_use_connections` stays at
this limit and `pool_waits_total` grows, the operations wait for the pool. Then raise the limit, and `max_connections`
of the server.

## Controller-manager

The controller-manager serves its metrics over HTTPS on the port `8443`, named `https-metrics`. Only the leader runs the
controllers, so only the leader has the values of the controller metrics.

### Stages

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_stage_transitions_total` | Counter | `stage`, `condition`, `status`, `reason` | The changes of the condition of a stage, by stage, condition, status and reason. |
| `accelerator_health_incident_unquarantine_duration_seconds` | Histogram | | The time from the creation of an `Incident` to the unquarantine of its node. A release with no quarantine before it adds no sample. |
| `accelerator_health_rule_set_matches_total` | Counter | `stage`, `rule_set` | The decisions that a rule won, by stage and rule. |
| `accelerator_health_rule_set_errors_total` | Counter | `stage`, `rule_set` | The evaluations of a rule that failed, by stage and rule. The stage `circuit-breaker` counts the failed matches of the breakers, by the name of the rule of the breaker. |

The `stage` label of `accelerator_health_stage_transitions_total` has the values `quarantine`, `drainer`,
`logcollector` and `remediation`. The rule metrics also have `revalidation`, and the trigger `NewNode` of the
`LifecyclePolicy` rules. The apiserver serves the rule metrics with the stage `incident-service` and the trigger
`Preflight`.

### Quarantine

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_quarantine_part_changes_total` | Counter | `part`, `direction` | The parts of a quarantine that a `Node` patch changed: by part (`cordon`, `taint` or `label`) and direction (`applied` or `removed`). |
| `accelerator_health_quarantine_repairs_total` | Counter | | The reconciles that applied a quarantine again after someone removed a part of it. |
| `accelerator_health_quarantine_breaker_state` | Gauge | `policy`, `breaker`, `state` | 1 for the state of a circuit breaker, and 0 for its other state: `CLOSED` or `TRIPPED`. |
| `accelerator_health_quarantine_breaker_nodes` | Gauge | `policy`, `breaker` | The number of the nodes of the pool of a breaker, which scales its percentages, at the last check. |
| `accelerator_health_quarantine_breaker_utilization` | Gauge | `policy`, `breaker` | The new quarantines of the window of a breaker divided by the number of the nodes of its pool, after the last check or admission. |
| `accelerator_health_quarantine_breaker_threshold_nodes` | Gauge | `policy`, `breaker`, `bound` | The most new quarantines in the window, in nodes, at the last check. The bound is `maxQuarantinedInWindow`, or `fleetSize` when the bound is more than the number of the nodes of the pool. |
| `accelerator_health_quarantine_breaker_quarantined_nodes` | Gauge | `policy`, `breaker` | The quarantines of the rule of the breaker that hold, with the node of the check. Only for a breaker with `maxQuarantined`. |
| `accelerator_health_quarantine_breaker_quarantined_threshold_nodes` | Gauge | `policy`, `breaker` | The most quarantines of the rule of the breaker that can hold, in nodes: `maxQuarantined`, at the last check. |
| `accelerator_health_quarantine_breaker_check_duration_seconds` | Histogram | `policy`, `breaker` | The duration of a check of a breaker that is not `TRIPPED`. |

The label `breaker` is the name of the rule of the breaker, and the label `policy` is the name of its policy.

### Drain

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_drainer_pod_evictions_total` | Counter | `result` | The eviction requests, by result: `evicted`, `pdb_blocked`, `throttled`, `not_found` or `error`. A `PodDisruptionBudget` refusal is `pdb_blocked`. Another `429` is `throttled`. |
| `accelerator_health_drainer_pod_force_deletions_total` | Counter | `workload_namespace` | The pods that the drain deleted with force, by the namespace of the pod. |
| `accelerator_health_drainer_force_delete_timeouts_total` | Counter | | The drain reconciles of the mode `DeleteAfterTimeout` that reached the timeout, and deleted the pods that were left with force. |

### Remediation

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_remediation_requests_total` | Counter | `action`, `result` | The `RemediationRequest`s that ended, by action and result: `Succeeded`, `Failed` or `Refused`. Each result of each action of `--remediation-action-priority` starts at 0. Another action starts at its first end, so `increase()` does not see that end. |

The watch of the leader counts each end once. An end at a change of the leader can stay uncounted.

### Incident Controller

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_ttl_incident_deletions_total` | Counter | | The `Incident`s that the incident controller deleted: with no impact one minute after the creation, after the unquarantine, or after the TTL. |
| `accelerator_health_incident_drain_start_time_seconds` | Gauge | `node` | The Unix time of the last transition of `Drained` of the node, while its drain runs: `Drained` is `InProgress` and `Quarantined` is `True` at the generation of the `Incident`, with no pause. |
| `accelerator_health_incident_remediation_failed_time_seconds` | Gauge | `node` | The Unix time of the last transition of `Remediated` of the node, while `Remediated` has the reason `Failed` and `Quarantined` is `True`: the quarantine stage holds the node. |
| `accelerator_health_incident_entry_unresolved` | Gauge | `node`, `type`, `reason` | 1 for each entry type and impact reason of the `Incident` of the node with an unresolved impact. Two unresolved reasons give two series. |
| `accelerator_health_incident_state` | Gauge | `node`, `state` | 1 for the state of the pipeline on the node: the latest stage condition at the generation of `Quarantined`, while `Quarantined` is `True`. The node has no series with no quarantine. |

The controller sets the gauges of a node at the end of each reconcile, from the `Incident`. It deletes them with the
`Incident`. They need no kube-state-metrics, and they work in each storage mode. The values of `state` are
`quarantined`, `draining`, `drain-succeeded`, `drain-failed`, `log-collecting`, `log-collection-succeeded`,
`remediating`, `remediation-succeeded` and `remediation-failed`. See
[Gauges of the Node](incident-controller.md#gauges-of-the-node).

### Lifecycle

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_validation_requests_total` | Counter | | The `ValidationRequest`s that the validation controller started. |
| `accelerator_health_validation_requests_completed_total` | Counter | `status` | The `ValidationRequest`s that ended, by status: `success` for `Succeeded`, `failure` for `Failed`. |
| `accelerator_health_validation_requests_duration_seconds` | Histogram | `status` | The time from the start of a `ValidationRequest` to its end, by status. |
| `accelerator_health_new_node_batches_total` | Counter | `result` | The tries to end a batch of new nodes with a `ValidationRequest`: `success` or `failure`. |
| `accelerator_health_new_node_batch_size` | Histogram | | The number of nodes of the `ValidationRequest` of each batch of new nodes. |

## Node-agent

The node-agent serves its metrics over HTTP on the port `2112`, named `metrics`.

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_pod_device_mapper_read_failures_total` | Counter | | The failed reads of the kubelet. |
| `accelerator_health_pod_device_mapper_last_read_success_time_seconds` | Gauge | | The Unix time of the last read of the kubelet that succeeded, or 0 before the first one. |

## Common Metrics

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `accelerator_health_build_info` | Gauge | `version`, `commit` | The build of the binary, with the value 1. Each binary serves it. |
| `accelerator_health_feature_flag_enabled` | Gauge | `service`, `flag` | The boolean options of each binary, by flag: 1 when the option is on, and 0 when it is off. Each binary serves it. The flag `valkey-lock` of the apiserver is 1 when `--valkey-address` names a Valkey. The flag `incidents-from-apiserver` of the controller-manager is 1 when `--apiserver-url` names an apiserver. |
| `controller_runtime_reconcile_total` | Counter | `controller`, `result` | The reconciles of each controller. |
| `controller_runtime_reconcile_errors_total` | Counter | `controller` | The failed reconciles of each controller. |
| `workqueue_depth` | Gauge | `name`, `controller`, `priority` | The items in the queue of each controller. |
| `leader_election_master_status` | Gauge | `name` | 1 on the leader of the controller-manager. |
| `rest_client_rate_limiter_duration_seconds` | Histogram | `verb`, `host` | The wait of the requests in the client rate limiter. |

## Alerts

With `metrics.prometheusRule.enabled`, the chart creates a `PrometheusRule` with these alerts. The annotation
`runbook_url` of each alert names its page in [Runbooks](runbooks/README.md). The value
`metrics.prometheusRule.runbookURL` sets the base URL of the pages.

| Alert | Severity | Fires when |
| --- | --- | --- |
| `AcceleratorHealthCircuitBreakerTripped` | `critical` | A circuit breaker of a rule is `TRIPPED`. The description gives the reset steps. |
| `AcceleratorHealthDrainTooLong` | `warning` | A drain waits for its pods for more than two hours. A paused `Incident` and a drain of an older generation do not count. |
| `AcceleratorHealthCredentialAbuseSuspected` | `warning` | The gRPC API refuses the credentials of callers for 10 minutes. |
| `AcceleratorHealthAuthReviewsUnavailable` | `critical` | The gRPC API refuses calls with `Unavailable` for 5 minutes: the reviews of the kube-apiserver fail. |
| `AcceleratorHealthReportsRateLimited` | `warning` | A rate limit of the gRPC API refused reports in 10 minutes. |
| `AcceleratorHealthNoLeader` | `critical` | No replica of the controller-manager holds the lease, or no replica runs, for 5 minutes. |
| `AcceleratorHealthReconcileErrors` | `warning` | The reconciles of a controller fail for 15 minutes. |
| `AcceleratorHealthWorkqueueBacklog` | `warning` | The queue of a controller holds more than 500 items for 15 minutes. |
| `AcceleratorHealthClientThrottled` | `warning` | The client rate limiter delays 1% of the requests by more than 1 second. |
| `AcceleratorHealthIncidentWriteFailures` | `warning` | The incident service fails to write `Incident`s. |
| `AcceleratorHealthReportsLost` | `info` | The history lost `IncidentReport`s in 10 minutes. |
| `AcceleratorHealthAPIServerDown` | `critical` | Prometheus gets the metrics of no replica of the apiserver for 5 minutes, also in the CRD mode. The rule reads `accelerator_health_incident_service_incidents_received_total`, so Prometheus must scrape the apiserver. |
| `AcceleratorHealthRemediationFailed` | `warning` | A remediation failed, and the quarantine stage holds the node. The label `node` names the node. |
| `AcceleratorHealthAPIServiceUnavailable` | `critical` | The kube-apiserver marks the `APIService` of the apiserver unavailable for 5 minutes. History and database modes only. |
| `AcceleratorHealthCacheInconsistent` | `critical` | A consistency check of the watch cache of the apiserver failed. Database mode only. |
| `AcceleratorHealthWatchBehind` | `warning` | The watch of the `Incident`s in the database is not caught up. Database mode only. |
| `AcceleratorHealthWatchLagUnknown` | `warning` | The watch of the `Incident`s in the database has no known lag. Database mode only. |
| `AcceleratorHealthPostgreSQLRetentionFailures` | `warning` | The deletes of the expired events in PostgreSQL fail for 15 minutes. With PostgreSQL only. |
| `AcceleratorHealthPostgreSQLPartitionFailures` | `warning` | The rotations of the weekly partitions of the `IncidentReport`s fail for 15 minutes. With PostgreSQL only. |

## Metrics Configuration

### Scrape the Metrics

Each binary serves its metrics on `/metrics` of one port:

| Binary | Port name | Default port | Value | Scheme | Token |
| --- | --- | --- | --- | --- | --- |
| apiserver | `https` | `10250` | `apiserver.port` | HTTPS | Yes |
| controller-manager | `https-metrics` | `8443` | `controllerManager.metricsPort` | HTTPS | Yes |
| node-agent | `metrics` | `2112` | `nodeAgent.metricsPort` | HTTP | No |

The apiserver and the controller-manager serve their metrics over HTTPS. A scrape needs a token with the right to get
the non-resource URL `/metrics`. The chart has the `ClusterRole` `<namespace>-metrics-reader` with this right:

```yaml
metrics:
  podMonitor:
    enabled: true
    interval: 30s
    labels:
      release: prometheus
    relabelings: []
  prometheusRule:
    enabled: true
    labels:
      release: prometheus
  reader:
    serviceAccount:
      name: prometheus-k8s
      namespace: monitoring
```

A Prometheus of the Prometheus Operator reads only the `PodMonitor`s that its `podMonitorSelector` selects, and only
the `PrometheusRule`s that its `ruleSelector` selects. Its `podMonitorNamespaceSelector` and `ruleNamespaceSelector`
must also select the namespace of the release. Find the selectors, and set their labels in `metrics.podMonitor.labels`
and `metrics.prometheusRule.labels`:

```bash
kubectl get prometheus -A -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}: {.spec.podMonitorSelector} {.spec.ruleSelector}{"\n"}{end}'
```

With `metrics.podMonitor.enabled`, the chart creates a `PodMonitor` of the Prometheus Operator. It also creates the
service account `metrics-reader` and a token Secret for the scrapes. The value `metrics.podMonitor.relabelings` adds
its relabelings to each endpoint of the `PodMonitor`, such as a label of the cluster. The value `metrics.reader.serviceAccount` binds
another service account to the `ClusterRole`, such as the account of your Prometheus.

The node-agent serves its metrics over HTTP, with no token. A `TokenReview` for each scrape of each node gives too much
load to the API server.

### Network Access

The `NetworkPolicy` of the chart lets each source call the secure port of the apiserver. A Prometheus in another
namespace needs a `NetworkPolicy` for the port `https-metrics` of the controller-manager. It also needs one for the
port `metrics` of the node-agent. See [Authentication](configuration/authentication.md#network-policy).

## Example Queries

```promql
# The nodes with an unresolved failure
accelerator_health_incident_entry_unresolved == 1

# The number of the nodes in each state of the pipeline
sum by (state) (accelerator_health_incident_state)

# The rate of the changes of a stage condition to Failed
sum by (stage, reason) (rate(accelerator_health_stage_transitions_total{reason="Failed"}[1h]))

# The share of RemediationRequests that fail, by action
sum by (action) (rate(accelerator_health_remediation_requests_total{result!="Succeeded"}[1d]))
  / sum by (action) (rate(accelerator_health_remediation_requests_total[1d]))

# The calls that the rate limits refuse
sum by (limit, tier) (rate(accelerator_health_grpc_rate_limit_refusals_total[5m]))
```
