# Runbooks

These pages help an operator who gets an alert of the pipeline. Each page gives the symptoms, the checks and the
fix. The annotation `runbook_url` of each alert of the chart names its page. The examples use the namespace
`kube-accelerator-health-operator`. Use the namespace of your release.

## The Pages and Their Alerts

| Page | Alerts | Use |
| --- | --- | --- |
| [Circuit Breaker](circuit-breaker.md) | `AcceleratorHealthCircuitBreakerTripped` | Find the cause of a trip, and reset the breaker. |
| [Quarantined Nodes](quarantined-nodes.md) | `AcceleratorHealthDrainTooLong`, `AcceleratorHealthRemediationFailed` | Find why a node stays in the pipeline, and end its response. |
| [Controller-manager](controller-manager.md) | `AcceleratorHealthNoLeader`, `AcceleratorHealthReconcileErrors`, `AcceleratorHealthWorkqueueBacklog`, `AcceleratorHealthClientThrottled` | Fix a controller-manager with no leader, or with slow or failed reconciles. |
| [Incident Service](incident-service.md) | `AcceleratorHealthCredentialAbuseSuspected`, `AcceleratorHealthAuthReviewsUnavailable`, `AcceleratorHealthReportsRateLimited`, `AcceleratorHealthIncidentWriteFailures`, `AcceleratorHealthReportsLost`, `AcceleratorHealthAPIServerDown` | Fix the refused reports and the failed writes of the gRPC API, and an apiserver with no replica. |
| [Incident Relay Socket](incident-relay-socket.md) | None | Fix a check that cannot report through the socket of the node-agent. |
| [Datastore Connection](datastore-connection.md) | `AcceleratorHealthWatchBehind`, `AcceleratorHealthWatchLagUnknown`, `AcceleratorHealthAPIServiceUnavailable`, `AcceleratorHealthCacheInconsistent` | Check the database of the apiserver, and the API of its resources. |
| [MongoDB Connection](mongodb-connection.md) | None | Fix the connection of the apiserver to MongoDB, and the retention of the history. |
| [The Lock of the Groups in Valkey](valkey-lock.md) | None | Fix the lock of the groups of MongoDB when Valkey does not answer. |
| [PostgreSQL Connection](postgresql-connection.md) | `AcceleratorHealthPostgreSQLRetentionFailures`, `AcceleratorHealthPostgreSQLPartitionFailures` | Fix the connection of the apiserver to PostgreSQL, the retention of its events, and the partitions of the history. |
| [CRD Mode](crd-mode.md) | None | Operate the pipeline when the `Incident`s are custom resources. |
| [Log Collection Failures](log-collection-failures.md) | None | Fix the pods of the log collection. |

## Before You Start

Find the state of the pipeline on the nodes:

```bash
kubectl get incidents
```

The columns show the reason of the condition of each stage. The gauge `accelerator_health_incident_state` shows the
state of each quarantined node.

To stop the response on one node while you work, pause its `Incident`. See [Stop the Response](../cancelling-breakfix.md).
