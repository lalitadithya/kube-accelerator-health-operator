# Runbook: PostgreSQL Connection

## Overview

With PostgreSQL, the apiserver keeps the `IncidentReport`s of the history mode in a PostgreSQL server of your own. The
writes commit in groups, one transaction for each group, and each watch holds a `LISTEN` connection. Once a minute,
one replica deletes the expired events, and rotates the weekly partitions of the `IncidentReport`s. This page covers the
failed deletes, the failed rotations, and the failed connections.

## Symptoms

- The apiserver pods do not start, or they are not ready.
- The metrics of [Datastore Connection](datastore-connection.md) show a symptom.
- The counter `accelerator_health_postgresql_retention_failures_total` or
  `accelerator_health_postgresql_partition_failures_total` grows.
- The log of the apiserver has `failed to connect to PostgreSQL`, `Failed to delete the expired events`, or
  `Failed to rotate the weekly partitions of the history`.

## Procedure

### 1. Read the Error

```bash
kubectl -n kube-accelerator-health-operator logs deployment/apiserver | grep -i postgresql
```

At its start, the apiserver tries to connect again each second, for up to `apiserver.postgresql.startTimeoutSeconds`.
Each failed try is in the log. The table gives the common errors:

| Error | Cause | What to do |
| --- | --- | --- |
| `connection refused`, or a timeout | The server does not run, or the network blocks it. | Check the server and its Service. |
| `session is read-only` | The connection string leads to a standby, or to a read-only server. | Use the Service of the primary, such as `<cluster>-rw` of CloudNativePG. |
| `certificate` or `x509` | The CA of `tlsSecret` does not sign the server certificate, or the host name differs. | Correct the CA, or the host of the connection string. |
| `password authentication failed`, or `certificate authentication failed` | The login is wrong. | Correct the Secret, or the `pg_hba` of the server. |
| `remaining connection slots are reserved`, or `too many clients` | The server has no free connection. | Raise `max_connections`. See [Connections](../configuration/postgresql-store.md#connections). |
| `failed to prepare the statement` | A statement of the ConfigMap `apiserver-postgresql-statements` is wrong. | Restore the file of the chart, and restart the apiserver. |
| `permission denied` | The user lacks a right on the schema or the database. | Grant the right `CREATE` on the schema. |

### 2. Check the Server

```sql
SELECT pg_is_in_recovery();
SELECT count(*) FROM pg_stat_activity WHERE application_name = 'kube-accelerator-health-apiserver';
SHOW max_connections;
```

The apiserver writes only to a primary. Each replica opens up to 35 connections with the defaults.

### 3. A Failed Retention

The counter `accelerator_health_postgresql_retention_failures_total` counts the failed deletes of the expired events.
While the deletes fail, the tables of the events grow:

```promql
accelerator_health_postgresql_table_size_bytes{table="events"}
```

The log of the apiserver at the level 2 has the error. A timeout of a delete tells that the server is slow, or that a
lock holds the table. Check the locks:

```sql
SELECT pid, state, wait_event_type, query FROM pg_stat_activity WHERE wait_event_type = 'Lock';
```

When the deletes work again, the next retention deletes the backlog in batches of 1,000 events.

### 4. Check the Pool

```promql
accelerator_health_postgresql_pool_in_use_connections
rate(accelerator_health_postgresql_pool_waits_total[5m])
```

When the pool stays full, the operations wait for a connection. Raise `apiserver.postgresql.maxOpenConnections`, and
`max_connections` of the server. See [PostgreSQL Store Configuration](../configuration/postgresql-store.md).

### 5. A Failed Rotation of the Partitions

The counter `accelerator_health_postgresql_partition_failures_total` counts the failed rotations of the weekly
partitions of the `IncidentReport`s. While the rotations fail, the expired reports stay. The partitions reach two weeks ahead. When the
rotations fail for longer, the creates of the reports fail, and the history loses them:

```promql
accelerator_health_postgresql_oldest_partition_age_seconds
rate(accelerator_health_postgresql_partition_misses_total[10m])
```

The log of the apiserver at the level 2 has the error:

| Error | Cause | What to do |
| --- | --- | --- |
| `lock timeout` | A long query on the table of the reports holds its lock, such as a large export or a backup. A create or a drop waits at most 2 seconds for the lock. | Find the query, and stop it, or let it end. The next minute tries again. |
| `has no week in its name`, or `does not start on a Monday` | The table has a partition that the apiserver did not create, such as a default partition. | Detach and drop that partition. |
| `permission denied`, or `must be owner` | The user cannot create or drop the partitions. | Give the user the right `CREATE` on the schema. The user must own the table of the reports. |

At the start of a pod, the apiserver rotates the partitions first. A long query on the table of the reports can then
make the rotation fail with a lock timeout. Then the start fails, and the pod starts again.

Find the long queries on the table of the reports, and list its partitions:

```sql
SELECT pid, now() - query_start AS age, state, query FROM pg_stat_activity
WHERE query ILIKE '%incidentreports_objects%' ORDER BY age DESC;
SELECT partitions.relname FROM pg_inherits
JOIN pg_class AS partitions ON partitions.oid = pg_inherits.inhrelid
WHERE pg_inherits.inhparent = 'accelerator_health.incidentreports_objects'::regclass;
```
