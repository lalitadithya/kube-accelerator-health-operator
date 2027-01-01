# Runbook: Datastore Connection

## Overview

The apiserver keeps the resources of its database in MongoDB or PostgreSQL. These are the `IncidentReport`s in the
history mode, and also the `Incident`s in the database mode, with MongoDB. It serves them as an aggregated API. In the database
mode, a watch of the database fills the watch cache of the `Incident`s. This page covers these symptoms:

| Symptom | Metric |
| --- | --- |
| The watch of the `Incident`s has no recent proof that it is caught up. Database mode only. | `accelerator_health_storage_watch_proof_time_seconds` of the resource `incidents` is old. |
| The watch of the `Incident`s did not prove that it is caught up since its start. Database mode only. | `accelerator_health_storage_watch_proof_time_seconds` of the resource `incidents` is 0. |
| The kube-apiserver marks the `APIService` of the apiserver unavailable. | `aggregator_unavailable_apiservice` of the kube-apiserver is 1. |
| A consistency check of the watch cache failed. Database mode only. | `apiserver_storage_consistency_checks_total` with the status `failure` grows. |

## Procedure

### 1. Check the Readiness of the Apiserver

```bash
kubectl -n kube-accelerator-health-operator get pods -l app.kubernetes.io/component=apiserver
kubectl get apiservice v1alpha1.api.accelerator-health.node.x-k8s.io
```

A replica that cannot reach its database is not ready after 3 failed probes. The check `storage-database` of
`/readyz` shows it. The secure port serves `/readyz` with no credentials:

```bash
kubectl -n kube-accelerator-health-operator port-forward pod/<apiserver-pod> 10250:10250 &
curl -k 'https://localhost:10250/readyz?verbose'
```

When no replica is ready, the kube-apiserver marks the `APIService` unavailable. Then each read and write of the
resources of the database fails. In the database mode, the controllers wait.

### 2. Check the Database

Read the log of the apiserver for the errors of the database:

```bash
kubectl -n kube-accelerator-health-operator logs deployment/apiserver | grep -i -e mongodb -e postgresql
```

Then follow the page of the database: [MongoDB Connection](mongodb-connection.md) or
[PostgreSQL Connection](postgresql-connection.md).

### 3. A Watch That Is Behind

The metric `accelerator_health_storage_watch_proof_time_seconds` holds the time of the last proof of each watch. A
missed event, or a failure that lasts longer than the tries of the watch, ends the watch. A watch that ends lists
again, and the metric `accelerator_health_storage_watch_ends_total` counts the ends by reason:

```promql
sum by (pod, reason) (increase(accelerator_health_storage_watch_ends_total{resource="incidents"}[30m]))
```

A watch that has no proof and no end waits for the database. Check the database, and its replication. A restart of
the replica of the watch starts the watch again.

### 4. An Inconsistent Cache

The consistency check compares the watch cache with a list of the database. A failure tells that the cache missed a
write, or that the database lost one. Restart the replica of the failed check to fill its cache again:

```bash
kubectl -n kube-accelerator-health-operator delete pod <apiserver-pod>
```

If the check fails again, the database can lose acknowledged writes. Check the replication of the database. For
PostgreSQL, see [Run PostgreSQL with CloudNativePG](../configuration/postgresql-store.md#run-postgresql-with-cloudnativepg).
