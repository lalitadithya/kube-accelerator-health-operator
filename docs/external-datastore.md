# Storage Modes

## Overview

The pipeline keeps the `Incident`s and the `IncidentReport`s in one of three storage modes:

| Mode | Chart value | Where the objects are | API group of the objects |
| --- | --- | --- | --- |
| CRD | The default | Custom resources in etcd | `accelerator-health.node.x-k8s.io` |
| MongoDB | `apiserver.mongodb.enabled: true` | A MongoDB 8.0 or later replica set | `api.accelerator-health.node.x-k8s.io` |
| PostgreSQL | `apiserver.postgresql.enabled: true` | A PostgreSQL 14 or later server | `api.accelerator-health.node.x-k8s.io` |

Use one mode at a time. The policies, the requests and the other resources are always custom resources.

### Why Do You Need This?

The CRD mode needs no database, and is the simplest. On a large cluster, the Incidents and the history of each report
can give etcd much load. A database mode moves this load out of etcd. The chart has no database server: you run
the database.

## How It Works

### CRD Mode

The chart installs the CRD of the `Incident`s, and with the history on, the CRD of the `IncidentReport`s. The apiserver
writes them through the kube-apiserver, and the controllers read them from the kube-apiserver.

> [!WARNING]
> The chart installs these CRDs from its templates. `helm uninstall` deletes the CRDs, with all their objects.

### Database Modes

In the MongoDB and PostgreSQL modes, the apiserver is an aggregated API server for the `Incident`s and the
`IncidentReport`s:

1. The chart creates the `APIService` `v1alpha1.api.accelerator-health.node.x-k8s.io`.
2. The kube-apiserver sends each request of this group to the Service `apiserver`.
3. The apiserver serves the `Incident`s from a watch cache over the database, and the `IncidentReport`s from the
   database.
4. The controllers read and write the `Incident`s in this group, with the flag `--incidents-from-apiserver`.
5. Only the apiserver connects to the database.

`kubectl get incidents` and `kubectl get incidentreports` work as in the CRD mode.

## Common Requirements

- The kube-apiserver must reach the secure port of the apiserver. The `NetworkPolicy` of the chart lets each source
  call this port.
- The apiserver must reach the database. Add a `NetworkPolicy` for the egress when your cluster limits it.
- The database or its volume must encrypt the data at rest. The apiserver does not encrypt the objects itself.

## Expected Behavior

- The apiserver keeps the semantics of a custom resource: server-side apply, the status subresource, finalizers, the
  generation and watch.
- The apiserver checks each write of the spec of an `Incident` with its own rules. A user changes only
  `spec.responsePaused`. The apiserver does not check the OpenAPI schema of the CRD.
- The readiness check of the Incidents fails until the first list of the watch cache. Then it stays ready, also during
  a failover of the database.
- A second readiness check reads the revision of the database each 10 seconds. After three failed reads in a row, it
  fails until a read succeeds. Thus a replica that loses the database leaves its Service, and a short failover does
  not remove it.
- In the PostgreSQL mode, a watch listens again after a lost connection or a failed read. It tries for up to 5
  minutes, then reads the events after its last revision. In the MongoDB mode, a watch goes on when the client of
  MongoDB starts the change stream again with the next revision. A missed event or a longer failure ends the watch.
  The watch cache, or the client of a watch of the reports, then lists again.
- A list of the `IncidentReport`s with a selector reads at most 100,000 reports for one page. It can return fewer
  reports than its limit, or none, with a continue token. A list with a selector and no limit that reads more gets
  `400 BadRequest`. A list of the `Incident`s with a selector reads all the `Incident`s.
- The writes of a resource that wait in a replica commit in groups: one transaction for each group, with at most
  `groupCommit.maxWrites` writes and `groupCommit.maxBytes` bytes of values. A write gets its answer only after the
  commit of its group. When a group fails, each of its writes gets the error, also when the result of the commit is
  not known. A group ends at the earliest deadline of its writes.
- In the MongoDB mode, the groups of a resource can take turns across the replicas with a lock in Valkey. The lock is
  off by default. See [The Lock of the Groups](configuration/mongodb-store.md#the-lock-of-the-groups).
- The metric of the number of the `IncidentReport`s is an estimate of the database, with no scan. MongoDB gives it from
  the metadata of its collection, and PostgreSQL from its statistics.
- The `IncidentReport`s serve create, get, list and watch, and no update or delete. A watch of the reports is a watch
  of the database, with no watch cache. See [Write an Exporter](event-exporter.md#watch-in-a-database-mode).
- The storage deletes the `IncidentReport`s after `apiserver.history.retention`, 4 weeks by default. PostgreSQL drops
  the partition of a week, and MongoDB deletes each report with a TTL index. The next page of a list reads at the
  older `resourceVersion` of the list. It does not have the reports that the retention deleted after that revision.
  See [Retention](apiserver.md#retention).
- A change of the mode moves no data. Install the pipeline again in the new mode.

## MongoDB Mode

### Requirements

- A replica set of MongoDB 8.0 or later. The apiserver uses transactions and change streams.
- A user with the role `readWrite` on the database, with the action `changeStream`. A change of the retention also
  needs the action `collMod`. See [The User](configuration/mongodb-store.md#the-user).
- A change stream for each watch: one for the watch cache of the `Incident`s, and one for each watch of the
  `IncidentReport`s. Each replica serves at most `apiserver.history.maxWatches` watches of the reports.
- A primary that the apiserver can reach. The apiserver reads and writes on the primary, with the concern `majority`.

The chart has no MongoDB server, because the server has the SSPL license.

### Configuration

Put the connection string in a Secret, and turn the mode on. Do not type the password in a command, because the shell
history keeps it. Write the connection string into a file with an editor, such as
`mongodb://accelerator-health:<password>@mongodb-0.mongodb:27017,mongodb-1.mongodb:27017/?replicaSet=rs0&tls=true&authSource=accelerator-health`.
`authSource` names the database where `createUser` made the user. Then make the Secret from the file, and remove the
file:

```bash
chmod 600 mongodb-uri
kubectl -n kube-accelerator-health-operator create secret generic mongodb-uri --from-file=uri=mongodb-uri
rm mongodb-uri
```

A secret manager can also make the Secret.

```yaml
apiserver:
  mongodb:
    enabled: true
    uriSecret:
      name: mongodb-uri
      key: uri
    tlsSecret:
      name: mongodb-tls
      clientCertificate: false
    database: accelerator-health
    timeout: 10s
```

For the TLS and the X.509 authentication, see [MongoDB Store Configuration](configuration/mongodb-store.md).

## PostgreSQL Mode

### Requirements

- PostgreSQL 14 or later.
- Up to 37 connections for each apiserver replica with the defaults. Set `max_connections` of the server for
  `apiserver.autoscaling.maxReplicas`, as [Connections](configuration/postgresql-store.md#connections) tells.
- The right `CREATE` on the database, or on a schema that exists. At its start, the apiserver makes its schema when
  it is absent, and its tables. From PostgreSQL 15, the schema `public` gives this right only to the owner of the
  database.
- A server that keeps each acknowledged commit after a failover: for example, CloudNativePG with synchronous
  replication. See [Run PostgreSQL with CloudNativePG](configuration/postgresql-store.md#run-postgresql-with-cloudnativepg).

### Configuration

Put the connection string in a Secret, and turn the mode on. The connection string has the host, the database, the user
and the password, and no TLS parameter. Do not type the password in a command, because the shell history keeps it.
Write the connection string into a file with an editor, such as
`postgresql://accelerator_health:<password>@postgresql.database.svc:5432/accelerator_health`. Then make the Secret from
the file, and remove the file:

```bash
chmod 600 postgresql-uri
kubectl -n kube-accelerator-health-operator create secret generic postgresql-uri --from-file=uri=postgresql-uri
rm postgresql-uri
```

```yaml
apiserver:
  postgresql:
    enabled: true
    uriSecret:
      name: postgresql-uri
      key: uri
    tlsSecret:
      name: postgresql-tls
      clientCertificate: false
    schema: accelerator_health
    sslmode: verify-full
    timeout: 10s
```

For the TLS, the `sslmode`, the client certificates and the file of the SQL statements, see
[PostgreSQL Store Configuration](configuration/postgresql-store.md).

## Monitor a Database Mode

The `PrometheusRule` of the chart adds these alerts in a database mode:

| Alert | Description |
| --- | --- |
| `AcceleratorHealthWatchBehind` | The watch of the `Incident`s has no proof that it is caught up for 25 minutes. |
| `AcceleratorHealthWatchLagUnknown` | The watch of the `Incident`s did not prove that it is caught up since its start. |
| `AcceleratorHealthAPIServiceUnavailable` | The kube-apiserver marks the `APIService` of the `Incident`s unavailable for 5 minutes. |
| `AcceleratorHealthCacheInconsistent` | A consistency check of the watch cache of the apiserver failed. |
| `AcceleratorHealthPostgreSQLRetentionFailures` | The deletes of the expired events fail for 15 minutes. PostgreSQL mode only. |
| `AcceleratorHealthPostgreSQLPartitionFailures` | The rotations of the weekly partitions of the `IncidentReport`s fail for 15 minutes. PostgreSQL mode only. |

The metrics of the storage have the prefixes `accelerator_health_storage_`, `accelerator_health_mongodb_` and
`accelerator_health_postgresql_`. See [Metrics](METRICS.md#storage).

## Known Limits

- In the database modes, a watch of the `IncidentReport`s needs the `resourceVersion` of a recent list: the events of
  5 minutes in PostgreSQL, the last 1024 revisions in MongoDB. A watch with no `resourceVersion` gets
  `400 BadRequest`. `kubectl get --watch` works, because it lists first.
- In the database modes, the retention deletes an `IncidentReport` with no `DELETED` event. etcd sends an event for
  each delete. A watch of the reports does not see the delete, and a client sees it when it lists again.
- In the CRD mode, no component deletes the `IncidentReport`s, and `--history-retention` does nothing. The history
  stays off by default. Keep it off in the CRD mode, or delete the old reports yourself.
- In the MongoDB mode, no snapshot holds a revision inside a group. An exact list at such a revision gets `410 Gone`.
  The consistency check of the watch cache then reports an error, and checks again after its period. The counter
  `accelerator_health_mongodb_too_old_total{reason="inside_group"}` counts these reads.
- In the database modes, a list of more than 1,000 `IncidentReport`s with no `limit` gets `400 BadRequest`. List in
  pages of at most 1,000.
- In the CRD mode, the webhook of the apiserver is off by default. With it off, RBAC alone protects the `Incident`s.
  Turn on `apiserver.incidentWebhook.enabled` in production. Then a write of a spec fails while no apiserver is
  ready.
