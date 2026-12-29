# PostgreSQL Store Configuration

## Overview

With PostgreSQL, the apiserver keeps the `Incident`s, the `IncidentReport`s, or both, in a PostgreSQL server of your
own. `apiserver.incidents.storage` and `apiserver.history.storage` place each resource. This document describes the
values and the flags of PostgreSQL. See [Storage Modes](../external-datastore.md) for how the modes work.

## Requirements

- PostgreSQL 14 or later.
- Up to 37 connections for each apiserver replica with the defaults. See [Connections](#connections).
- The right `CREATE` on the database, or on a schema that exists.
- A server that keeps each acknowledged commit after a failover. For CloudNativePG, see
  [Run PostgreSQL with CloudNativePG](#run-postgresql-with-cloudnativepg).

At its start, the apiserver makes its schema when it is absent, and its tables. From PostgreSQL 15, the schema
`public` gives the right `CREATE` only to the owner of the database. Thus give the user a schema of its own:

```sql
CREATE ROLE apiserver LOGIN;
CREATE SCHEMA accelerator_health AUTHORIZATION apiserver;
```

## Configuration Reference

```yaml
apiserver:
  postgresql:
    enabled: true
    uriSecret:
      name: postgresql-uri
      key: uri
    tlsSecret:
      name: postgresql-tls
      clientCertificate: true
    schema: accelerator_health
    sslmode: verify-full
    timeout: 10s
    connectTimeout: 3s
    startTimeoutSeconds: 120
    maxOpenConnections: 25
    maxIdleConnections: 10
    connectionLifetime: 1h
    groupCommit:
      maxWrites: 256
      maxBytes: 1572864
```

| Value | Flag | Description |
| --- | --- | --- |
| `enabled` | `--postgresql-uri-file` | Use PostgreSQL as the database of the apiserver. The flag names the file of the connection string. |
| `uriSecret.name`, `uriSecret.key` | `--postgresql-uri-file` | The Secret with the connection string of PostgreSQL, and its key. |
| `tlsSecret.name` | `--postgresql-ca-file` | The Secret with the TLS files of PostgreSQL: `ca.crt`, and `tls.crt` and `tls.key`. Empty for no TLS files. |
| `tlsSecret.clientCertificate` | `--postgresql-cert-file`, `--postgresql-key-file` | True: the Secret has `tls.crt` and `tls.key`, the client certificate of the user. |
| `schema` | `--postgresql-schema` | The schema of the apiserver. |
| `sslmode` | `--postgresql-sslmode` | The `sslmode` of the connections. |
| `timeout` | `--postgresql-timeout` | The longest time of one operation on PostgreSQL, and of a write with its wait for its group. |
| `connectTimeout` | `--postgresql-connect-timeout` | The longest time of the start of one connection: TCP, TLS and the login, in whole seconds. |
| `startTimeoutSeconds` | `--postgresql-start-timeout` | The longest time of the tries of the first connection at the start of a replica, in seconds. |
| `maxOpenConnections` | `--postgresql-max-open-connections` | The most connections of the pool of each replica. |
| `maxIdleConnections` | `--postgresql-max-idle-connections` | The most idle connections that the pool of each replica keeps. |
| `connectionLifetime` | `--postgresql-connection-lifetime` | The longest life of a connection of the pool. |
| `groupCommit.maxWrites` | `--postgresql-group-max-writes` | The most writes of one group. |
| `groupCommit.maxBytes` | `--postgresql-group-max-bytes` | The most bytes of the values of one group. The first write of a group always goes in. |
| None | `--postgresql-statements-file` | The SQL of PostgreSQL. The chart mounts it from a ConfigMap. See [The SQL Statements](#the-sql-statements). |

Use one database at a time. The chart refuses both databases. A database needs `apiserver.incidents.storage: database`,
or `apiserver.history.storage: database`, or both. In the history mode, the schema has only the tables of the
`IncidentReport`s.

### The Connection String

The connection string comes from a file, because it can hold a password. It has the host, the database, the user, and
the password for a password authentication. It has no TLS parameter: the flags set them.

```text
postgresql://apiserver:<password>@postgresql.database.svc:5432/accelerator_health
```

The apiserver also takes a string of `key=value` pairs. A connection string that sets `sslmode`, `sslrootcert`,
`sslcert`, `sslkey`, `connect_timeout`, `idle_in_transaction_session_timeout` or `target_session_attrs` stops the start.
The apiserver sets them from its flags.

The apiserver also sets `binary_parameters=yes`, unless the connection string sets `binary_parameters`. Then each
statement with parameters takes one round trip, and the keys and the values go as binary data.

### TLS and the Authentication

| `sslmode` | TLS |
| --- | --- |
| `verify-full` | TLS, with a check of the CA and of the host name. The chart default. |
| `verify-ca` | TLS, with a check of the CA. |
| `require` | TLS. With a CA file, a check of the CA, as `verify-ca`. With no CA file, no check of the certificate. |
| `prefer`, `allow` | TLS or no TLS. `prefer` tries TLS first, and `allow` tries no TLS first. |
| `disable` | No TLS. Set no `tlsSecret`. |

The apiserver has no default `sslmode`, because `allow` and `prefer` can connect with no TLS. Choose the mode. The
chart default is `verify-full`.

The Secret of `tlsSecret.name` holds the CA of the server certificate in `ca.crt`. With `tls.crt` and `tls.key`, the
apiserver sends this client certificate. Thus the server can ask for the password, the client certificate, or both.
The apiserver reads the TLS files again for each new connection.

With no TLS files, a connection uses the files of `~/.postgresql`. The image of the apiserver has none, so set
`tlsSecret` for a server with TLS.

### The Start and the Failovers

At its start, the apiserver connects to PostgreSQL. After a failed try, it tries again each second for up to
`startTimeoutSeconds`, and it logs each failed try. Then the start stops with the last error. The `startupProbe` of the
chart waits for this time, and for `apiserver.startupSeconds` more.

A connection that does not start within `connectTimeout` fails. After a failover, a connection to the failed primary
waits for this time. Thus keep it short. A new primary of CloudNativePG takes 2 to 4 seconds.

The apiserver sets `target_session_attrs=read-write`. Thus each new connection refuses a standby or a read-only
server, such as an old primary. When a connection of the pool fails, the apiserver closes the idle connections of its
pool. These connections likely go to the same failed server.

### Rotate the Password

The apiserver reads the connection string only at its start. A new connection string in the Secret changes the
mounted file, but each replica keeps the old password. PostgreSQL keeps one password for each role. Thus rotate the
password with a second role, in these steps:

1. Create a second role that is a member of the role of the apiserver, and keep the old role. In `psql`, set its
   password with `\password`, so that no log keeps the password:

   ```sql
   CREATE ROLE apiserver_2 LOGIN IN ROLE apiserver;
   \password apiserver_2
   ```

2. Let the new role log in, with a line for it in `pg_hba.conf`, as the line of the old role.
3. Write the connection string of the new role into a file with an editor, and replace the Secret:

   ```bash
   chmod 600 postgresql-uri
   kubectl -n kube-accelerator-health-operator create secret generic postgresql-uri --from-file=uri=postgresql-uri \
     --dry-run=client -o yaml | kubectl replace -f -
   rm postgresql-uri
   ```

4. Restart the apiserver, and wait until each new replica is ready. A replica is ready only after it reads PostgreSQL:

   ```bash
   kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver
   kubectl -n kube-accelerator-health-operator rollout status deployment/apiserver
   ```

5. Only after the rollout ends, give the objects of the old role to the new role, and remove the old role:

   ```sql
   REASSIGN OWNED BY apiserver TO apiserver_2;
   DROP OWNED BY apiserver;
   DROP ROLE apiserver;
   ```

The client certificate needs no restart: the apiserver reads the TLS files again for each new connection. A
certificate for a new role needs the common name of that role.

## The SQL Statements

The apiserver reads its SQL from a YAML file at its start: a `PostgreSQLStatements` object. The chart puts
`files/postgresql/statements.yaml` in the ConfigMap `apiserver-postgresql-statements`, and mounts it:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: PostgreSQLStatements
metadata:
  name: postgresql-statements
spec:
  readRevision: SELECT revision FROM {meta}
  lockRevision: SELECT revision FROM {meta} FOR UPDATE
```

The names in braces are placeholders: `{schema}`, `{meta}`, `{objects}`, `{events}` and `{eventsKey}`. For each
resource, the apiserver puts the quoted names of its schema, tables and index in their place. A partition of the
history has three more: `{partition}` is its quoted name. `{start}` is its first key, and `{end}` is the first key
after it, both in hex. Each of these errors stops the start:

- The file is absent.
- The file has an unknown name, or it has no statement for a name.
- PostgreSQL refuses to `PREPARE` a statement. Before its first write, the apiserver prepares each statement that is not
  DDL.

The binary has no SQL of its own. A change of the ConfigMap starts to work after a restart of the apiserver pods. A
chart upgrade with other SQL restarts them.

> [!WARNING]
> The apiserver runs the SQL of this ConfigMap with the rights of its database user. Thus a user who can change the
> ConfigMap can run SQL with these rights. Give the right to change it only to the operators of the database.

## The Data

Each resource has three tables in the schema of the apiserver:

| Table | Content |
| --- | --- |
| `<resource>_meta` | The revision counter of the resource. |
| `<resource>_objects` | The current object of each key. |
| `<resource>_events` | One event for each write, for the watches. |

The writes of a resource that wait in a replica commit in groups. Each group is one transaction: it takes the row lock
of the counter first, reads the objects of its keys, writes the objects and their events, and notifies once. The lock
orders the groups of all the replicas, so the revisions stay dense and in commit order. A group has one flush of the
WAL, and one wait for the synchronous standby.

A write that a stored object refuses, such as a create of an object that exists, gets its answer at once. Under the
row lock, the read sees only the commits that ended, and a commit ends after the synchronous standby has it. Each
other write gets its answer after the commit of its group.

A watch waits for a notification on a `LISTEN` connection of its own, with no poll: the watch cache of the `Incident`s,
and each watch of the `IncidentReport`s. A notification of a revision that the watch sent starts no read. After a lost
connection or a failed read, the watch listens again, with a longer wait at each try, for up to 5 minutes. Then it
reads the events after its last revision.

Once a minute, the apiserver deletes the events older than 5 minutes. For each resource, only the replica with an
advisory lock deletes. It deletes 1,000 events in each transaction, and each transaction commits. Thus a large backlog
makes no long transaction. The alert `AcceleratorHealthPostgreSQLRetentionFailures` fires when the deletes fail for 15
minutes.

PostgreSQL ends the transaction of a frozen apiserver after the timeout of the client. The apiserver never cancels a
commit: the deadline of the connection limits it. See [Synchronous Replication](#synchronous-replication).

### The Partitions of the History

The table of the `IncidentReport`s, `incidentreports_objects`, has a range partition of its keys for each UTC week. A
key is the name of a report, a UUIDv7, after a prefix. Thus the keys of a week are a range of the keys. The name of a
partition ends with the first day of its week, a Monday: for example, `incidentreports_objects_20261221`.

At its start and each minute, a replica rotates the partitions in one transaction, under the advisory lock of the
setup:

1. It drops each partition whose newest report is older than `apiserver.history.retention`. Thus a report stays for
   the retention, plus up to one week. A drop sends no event to a watch.
2. It creates the absent partitions from the week of its clock to two weeks ahead. Thus a replica with a clock that is
   some days ahead still finds its partition.

A create or a drop of a partition locks the whole table of the reports, and the writes of the reports wait behind it.
Thus the rotation waits at most 2 seconds for its lock behind a long query, with `lock_timeout`. Then it fails, and
the next minute tries again. The partitions of two weeks ahead give time for these tries. At the start of a replica,
the same timeout fails the start, and the pod starts again.

The table has no default partition. A create of a report that no partition holds fails with the error
`no weekly partition of ... holds the key`, and the counter `accelerator_health_postgresql_partition_misses_total`
counts it. Such a name is older than the oldest week, or more than two weeks ahead of the clocks of the replicas. A
partition of another name, such as a default partition, fails each rotation.

The alert `AcceleratorHealthPostgreSQLPartitionFailures` fires when the rotations fail for 15 minutes. See
[PostgreSQL Connection](../runbooks/postgresql-connection.md#5-a-failed-rotation-of-the-partitions).

## Connections

Each apiserver replica opens these connections:

- Up to `maxOpenConnections` connections in its pool: 25 by default.
- One `LISTEN` connection for the watch cache of the `Incident`s, and one more while this watch starts again.
- One `LISTEN` connection for each watch of the `IncidentReport`s: up to `apiserver.history.maxWatches`, 10 by
  default.

Thus a replica opens up to 37 connections with the defaults, or 27 with no watch of the reports. During a rollout, the
chart starts one more replica. A replica that stops keeps its connections for up to 85 seconds. Thus set
`max_connections` of the server to this sum, or more:

```text
(autoscaling.maxReplicas + 2) × (maxOpenConnections + 2 + history.maxWatches) + superuser_reserved_connections
```

At 4 replicas with the defaults, the sum is 6 × 37 + 3 = 225. With no watch of the reports, it is 6 × 27 + 3 = 165.
Also add the connections of your other clients. A connection pooler in transaction mode cannot carry `LISTEN`. Thus
connect the apiserver to the server directly.

## Run PostgreSQL with CloudNativePG

[CloudNativePG](https://cloudnative-pg.io) runs PostgreSQL in Kubernetes. This section gives the settings of a cluster
for the apiserver.

### Synchronous Replication

Use these settings:

- 3 instances: one primary and two standbys.
- Synchronous replication with `dataDurability: required`: each commit waits for one standby.
- `failoverQuorum: true`: CloudNativePG promotes only a standby that has each acknowledged commit.
- `max_connections` for your replicas: 500 for 10 apiserver replicas. See [Connections](#connections).

CloudNativePG replicates asynchronously by default. After an asynchronous failover, the new primary can lack the last
commits. Then it gives the revisions of these commits to other writes. Thus the watch caches and the clients can miss
writes. Synchronous replication keeps each commit on a standby before the write returns success.

The cost: each commit waits for the standby, so the write rate falls. With `dataDurability: required`, the writes stop
while no standby is healthy.

A cancel of a commit ends its wait for the standby, and the primary keeps the commit alone. Thus the apiserver never
cancels a commit. When a commit waits longer than `timeout`, the write fails, and the apiserver reports no success.

### The Cluster

This minimal `Cluster` has these settings. The role `apiserver` owns the database, and it logs in only with a client
certificate over TLS:

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: pg
  namespace: database
spec:
  instances: 3
  storage:
    size: 60Gi
  bootstrap:
    initdb:
      database: accelerator
      owner: apiserver
  postgresql:
    parameters:
      max_connections: "500"
    pg_hba:
      - hostssl accelerator apiserver all cert
    synchronous:
      method: any
      number: 1
      dataDurability: required
      failoverQuorum: true
  affinity:
    enablePodAntiAffinity: true
    podAntiAffinityType: required
    topologyKey: kubernetes.io/hostname
```

### The Connection to the Cluster

- The connection string names the Service `<cluster>-rw`, which leads to the primary.
- The sslmode is `verify-full`, with the CA of the cluster: `ca.crt` of the Secret `<cluster>-ca`.
- The client certificate has the common name `apiserver`, and the CA of the cluster signs it. The command
  `kubectl cnpg certificate` of the CloudNativePG plugin makes it.

```bash
kubectl -n kube-accelerator-health-operator create secret generic postgresql-uri \
  --from-literal=uri='postgresql://apiserver@pg-rw.database.svc:5432/accelerator'
kubectl -n kube-accelerator-health-operator create secret generic postgresql-tls \
  --from-file=ca.crt=ca.crt --from-file=tls.crt=apiserver.crt --from-file=tls.key=apiserver.key
```

```yaml
apiserver:
  postgresql:
    enabled: true
    uriSecret:
      name: postgresql-uri
    tlsSecret:
      name: postgresql-tls
    sslmode: verify-full
```

## Metrics

The storage metrics have the prefix `accelerator_health_storage_`, and the PostgreSQL metrics have the prefix
`accelerator_health_postgresql_`: the retention failures, the partitions of the history, the pool of the connections
and the size of the tables. See [Metrics](../METRICS.md#postgresql).
