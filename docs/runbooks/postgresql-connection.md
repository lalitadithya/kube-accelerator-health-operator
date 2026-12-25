# Runbook: PostgreSQL Connection

## Overview

In the PostgreSQL mode, the apiserver keeps the `Incident`s and the `IncidentReport`s in a PostgreSQL server of your
own. The writes commit in groups, one transaction for each group, and each watch holds a `LISTEN` connection. Once a
minute, one replica deletes the expired events of each resource. This page covers the alert
`AcceleratorHealthPostgreSQLRetentionFailures`, and the failed connections.

## Symptoms

- The apiserver pods do not start, or they are not ready.
- The alerts of [Datastore Connection](datastore-connection.md) fire.
- The log of the apiserver has `failed to connect to PostgreSQL`, or `Failed to delete the expired events`.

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

The apiserver writes only to a primary. Each replica opens up to 37 connections with the defaults.

### 3. A Failed Retention

The alert fires when the deletes of the expired events fail for 15 minutes. Then the tables of the events grow:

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
