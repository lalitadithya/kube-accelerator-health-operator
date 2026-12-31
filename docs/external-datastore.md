# Storage Modes

## Overview

The pipeline keeps the `Incident`s and the `IncidentReport`s as custom resources in etcd, or in the database of the
apiserver. MongoDB can keep both, and PostgreSQL keeps only the `IncidentReport`s. Two chart values place them:

| Value | Values | What it places |
| --- | --- | --- |
| `apiserver.incidents.storage` | `crd`, the default, or `database` | The `Incident`s. |
| `apiserver.history.storage` | `crd` or `database`, necessary with `apiserver.history.enabled` | The `IncidentReport`s. |

`apiserver.mongodb.enabled` or `apiserver.postgresql.enabled` gives the database, one at most. The values make three
modes:

| Mode | `incidents.storage` | `history.storage` | Database | API group of the `Incident`s | API group of the `IncidentReport`s |
| --- | --- | --- | --- | --- | --- |
| CRD | `crd` | `crd`, or no history | None | `accelerator-health.node.x-k8s.io` | `accelerator-health.node.x-k8s.io` |
| History | `crd` | `database` | MongoDB or PostgreSQL | `accelerator-health.node.x-k8s.io` | `api.accelerator-health.node.x-k8s.io` |
| Database | `database` | `database`, or no history | MongoDB | `api.accelerator-health.node.x-k8s.io` | `api.accelerator-health.node.x-k8s.io` |

The database mode is also the MongoDB mode. The chart and the apiserver refuse three other cases.
`incidents.storage: database` with PostgreSQL is an error, because PostgreSQL keeps only the history.
`incidents.storage: database` with `history.storage: crd` puts the reports into etcd, but the database keeps the
`Incident`s out of etcd. A database that keeps no resource is an error of the values. The policies, the requests and
the other resources are always custom resources.

### Choose a Setup

The pipeline supports three setups:

1. **The CRD mode with no history**: the chart default, for development and test. It needs no database.
2. **The history mode**: the `Incident`s stay custom resources, and the history goes into PostgreSQL or MongoDB. Use the
   database that you have. The `Incident`s are in etcd, so a burst of failures has the limits of the CRD mode. In
   PostgreSQL, the history takes 3.1 to 6.3 times the disk of MongoDB.
3. **The database mode**: MongoDB keeps the `Incident`s and the history, for large clusters. No `Incident` uses the
   quota of etcd. Each apiserver pod keeps each `Incident` in the memory of its watch cache.

The CRD mode can also keep the history as custom resources, for a short test.

A measurement sent the failures of 5,000 nodes at one time. With MongoDB for both, the event ended in 549 seconds. In
the CRD mode, the calls of 39% of the nodes ended at the client deadline of 10 seconds. Thus use the database mode when
thousands of nodes can fail at one time.

### Why Do You Need This?

The CRD mode needs no database, and is the simplest. On a large cluster, the Incidents and the history of each report
can give etcd much load. The history is most of this load: see
[The Cost of Reports as Custom Resources](apiserver.md#the-cost-of-reports-as-custom-resources). The history mode
moves only the reports out of etcd, and the database mode moves both. The chart has no database server: you run the
database.

## How It Works

### CRD Mode

The chart installs the CRD of the `Incident`s, and with the history on, the CRD of the `IncidentReport`s. The apiserver
writes them through the kube-apiserver, and the controllers read them from the kube-apiserver. With the history on, the
chart also runs the `incidentreport` controller, which deletes each report one hour after its creation.

> [!WARNING]
> The chart installs these CRDs from its templates. `helm uninstall` deletes the CRDs, with all their objects.

### History Mode

In the history mode, the `Incident`s stay custom resources, as in the CRD mode. The apiserver serves only the
`IncidentReport`s from the database, MongoDB or PostgreSQL:

1. The chart installs the CRD of the `Incident`s, and the `APIService` `v1alpha1.api.accelerator-health.node.x-k8s.io`.
2. The incident service applies the impacts of each agent to the `Incident` through the kube-apiserver, as in the CRD
   mode. It creates the `IncidentReport`s in the database.
3. The controllers read and write the `Incident`s through the kube-apiserver.
4. The apiserver has no watch cache of the `Incident`s. It serves the reports from the database, with the watch of the
   reports and the retention.

### Database Mode

In the database mode, the apiserver is an aggregated API server for the `Incident`s and the `IncidentReport`s in
MongoDB:

1. The chart creates the `APIService` `v1alpha1.api.accelerator-health.node.x-k8s.io`.
2. The kube-apiserver sends each request of this group to the Service `apiserver`.
3. The apiserver serves the `Incident`s from a watch cache over the database, and the `IncidentReport`s from the
   database.
4. The controllers read and write the `Incident`s in this group, with the flag `--apiserver-url`. They send these
   requests straight to the Service `apiserver`, not through the kube-apiserver. See
   [The Direct Path of the Controllers](apiserver.md#the-direct-path-of-the-controllers).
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
- The apiserver checks no write of the spec of an `Incident`, and does not check the OpenAPI schema of the CRD. RBAC
  alone guards the `Incident`s, as in the CRD mode.
- With the `Incident`s in the database, a readiness check fails until the first list of the watch cache. Then it
  stays ready, also during a failover of the database.
- A readiness check reads the revision of the database each 10 seconds. After three failed reads in a row, it fails
  until a read succeeds. Thus a replica that loses the database leaves its Service, and a short failover does not
  remove it.
- With PostgreSQL, a watch listens again after a lost connection or a failed read. It tries for up to 5 minutes, then
  reads the events after its last revision. With MongoDB, a watch goes on when the client of MongoDB starts the change
  stream again with the next revision. A missed event or a longer failure ends the watch. The watch cache, or the
  client of a watch of the reports, then lists again.
- A list of the `IncidentReport`s with a selector reads at most 100,000 reports for one page. It can return fewer
  reports than its limit, or none, with a continue token. A list with a selector and no limit that reads more gets
  `400 BadRequest`. A list of the `Incident`s with a selector reads all the `Incident`s.
- The writes of a resource that wait in a replica commit in groups: one transaction for each group, with at most
  `groupCommit.maxWrites` writes and `groupCommit.maxBytes` bytes of values. A write gets its answer only after the
  commit of its group. When a group fails, each of its writes gets the error, also when the result of the commit is
  not known. A group ends at the earliest deadline of its writes.
- With MongoDB, the groups of a resource can take turns across the replicas with a lock in Valkey. The lock is off by
  default. See [The Lock of the Groups](configuration/mongodb-store.md#the-lock-of-the-groups).
- The metric of the number of the `IncidentReport`s is an estimate of the database, with no scan. MongoDB gives it from
  the metadata of its collection, and PostgreSQL from its statistics.
- The `IncidentReport`s serve create, get, list and watch, and no update or delete. A watch of the reports is a watch
  of the database, with no watch cache. See [Write an Exporter](event-exporter.md#watch-of-a-database).
- The storage deletes the `IncidentReport`s after `apiserver.history.retention`, one week by default. PostgreSQL drops
  the partition of a week, and MongoDB deletes each report with a TTL index. The next page of a list reads at the
  older `resourceVersion` of the list. It does not have the reports that the retention deleted after that revision.
  See [Retention](apiserver.md#retention).
- A change of the mode moves no data. Install the pipeline again in the new mode.

## MongoDB

### Requirements

- A replica set of MongoDB 8.0 or later. The apiserver uses transactions and change streams.
- A user with the role `readWrite` on the database, with the action `changeStream`. A change of the retention also
  needs the action `collMod`. See [The User](configuration/mongodb-store.md#the-user).
- A change stream for each watch: one for the watch cache of the `Incident`s of the database, and one for each watch of
  the `IncidentReport`s. Each replica serves at most `apiserver.history.maxWatches` watches of the reports.
- A primary that the apiserver can reach. The apiserver reads and writes on the primary, with the concern `majority`.

The chart has no MongoDB server, because the server has the SSPL license.

### Configuration

Put the connection string in a Secret, turn MongoDB on, and place the resources in it. Do not type the password in a
command, because the shell history keeps it. Write the connection string into a file with an editor, such as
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
  incidents:
    storage: database
  history:
    enabled: true
    storage: database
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

For the history mode, set `incidents.storage` to `crd`. For the TLS and the X.509 authentication, see
[MongoDB Store Configuration](configuration/mongodb-store.md).

## PostgreSQL

### Requirements

- PostgreSQL 14 or later.
- Up to 35 connections for each apiserver replica with the defaults. Set `max_connections` of the server for
  `apiserver.autoscaling.maxReplicas`, as [Connections](configuration/postgresql-store.md#connections) tells.
- The right `CREATE` on the database, or on a schema that exists. At its start, the apiserver makes its schema when
  it is absent, and its tables. From PostgreSQL 15, the schema `public` gives this right only to the owner of the
  database.
- A server that keeps each acknowledged commit after a failover: for example, CloudNativePG with synchronous
  replication. See [Run PostgreSQL with CloudNativePG](configuration/postgresql-store.md#run-postgresql-with-cloudnativepg).

### Configuration

Put the connection string in a Secret, turn PostgreSQL on, and place the history in it. The connection string has
the host, the database, the user and the password, and no TLS parameter. Do not type the password in a command,
because the shell history keeps it. Write the connection string into a file with an editor, such as
`postgresql://accelerator_health:<password>@postgresql.database.svc:5432/accelerator_health`. Then make the Secret from
the file, and remove the file:

```bash
chmod 600 postgresql-uri
kubectl -n kube-accelerator-health-operator create secret generic postgresql-uri --from-file=uri=postgresql-uri
rm postgresql-uri
```

```yaml
apiserver:
  incidents:
    storage: crd
  history:
    enabled: true
    storage: database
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

PostgreSQL keeps only the history, so `incidents.storage` stays `crd`. For the TLS, the `sslmode`, the client
certificates and the file of the SQL statements, see [PostgreSQL Store Configuration](configuration/postgresql-store.md).

## Monitor the Database

The `PrometheusRule` of the chart adds these alerts with a database:

| Alert | Description |
| --- | --- |
| `AcceleratorHealthWatchBehind` | The watch of the `Incident`s has no proof that it is caught up for 25 minutes. Database mode only. |
| `AcceleratorHealthWatchLagUnknown` | The watch of the `Incident`s did not prove that it is caught up since its start. Database mode only. |
| `AcceleratorHealthAPIServiceUnavailable` | The kube-apiserver marks the `APIService` of the apiserver unavailable for 5 minutes. |
| `AcceleratorHealthCacheInconsistent` | A consistency check of the watch cache of the apiserver failed. Database mode only. |
| `AcceleratorHealthPostgreSQLRetentionFailures` | The deletes of the expired events fail for 15 minutes. PostgreSQL only. |
| `AcceleratorHealthPostgreSQLPartitionFailures` | The rotations of the weekly partitions of the `IncidentReport`s fail for 15 minutes. PostgreSQL only. |

The metrics of the storage have the prefixes `accelerator_health_storage_`, `accelerator_health_mongodb_` and
`accelerator_health_postgresql_`. See [Metrics](METRICS.md#storage).

## Known Limits

- With the reports in a database, a watch of the `IncidentReport`s needs the `resourceVersion` of a recent list: the
  events of 5 minutes in PostgreSQL, the last 1024 revisions in MongoDB. A watch with no `resourceVersion` gets
  `400 BadRequest`. `kubectl get --watch` works, because it lists first.
- With the reports in a database, the retention deletes an `IncidentReport` with no `DELETED` event. etcd sends an
  event for each delete. A watch of the reports does not see the delete, and a client sees it when it lists again.
- In the CRD mode, the incidentreport controller deletes each `IncidentReport` one hour after its creation. No flag
  changes this time, and `--history-retention` does not apply. The history stays off by default. Keep it off in the CRD
  mode, or use the history mode.
- With MongoDB, no snapshot holds a revision inside a group. An exact list at such a revision gets `410 Gone`. The
  consistency check of the watch cache then reports an error, and checks again after its period. The counter
  `accelerator_health_mongodb_too_old_total{reason="inside_group"}` counts these reads.
- With the reports in a database, a list of more than 1,000 `IncidentReport`s with no `limit` gets `400 BadRequest`.
  List in pages of at most 1,000.
