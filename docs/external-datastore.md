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
- A lost connection or a missed event ends a watch of the database. The watch cache then lists again.
- The `IncidentReport`s serve create, get and list, and no watch, update or delete.
- A change of the mode moves no data. Install the pipeline again in the new mode.

## MongoDB Mode

### Requirements

- A replica set of MongoDB 8.0 or later. The apiserver uses transactions and change streams.
- A user with the role `readWrite` on the database, with the action `changeStream`.
- A primary that the apiserver can reach. The apiserver reads and writes on the primary, with the concern `majority`.

The chart has no MongoDB server, because the server has the SSPL license.

### Configuration

Put the connection string in a Secret, and turn the mode on:

```bash
kubectl -n kube-accelerator-health-operator create secret generic mongodb-uri \
  --from-literal=uri='mongodb://accelerator-health:<password>@mongodb-0.mongodb:27017,mongodb-1.mongodb:27017/?replicaSet=rs0&tls=true'
```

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
- Up to 27 connections for each apiserver replica. Set `max_connections` of the server for
  `apiserver.autoscaling.maxReplicas`.
- The right `CREATE` on the database, or on a schema that exists. At its start, the apiserver makes its schema when
  it is absent, and its tables. From PostgreSQL 15, the schema `public` gives this right only to the owner of the
  database.

### Configuration

Put the connection string in a Secret, and turn the mode on. The connection string has the host, the database, the user
and the password, and no TLS parameter:

```bash
kubectl -n kube-accelerator-health-operator create secret generic postgresql-uri \
  --from-literal=uri='postgresql://accelerator_health:<password>@postgresql.database.svc:5432/accelerator_health'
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

For the TLS, the `sslmode` and the client certificates, see
[PostgreSQL Store Configuration](configuration/postgresql-store.md).

## Monitor a Database Mode

The `PrometheusRule` of the chart adds these alerts in a database mode:

| Alert | Description |
| --- | --- |
| `AcceleratorHealthWatchBehind` | A watch of the database has no proof that it is caught up for 25 minutes. |
| `AcceleratorHealthWatchLagUnknown` | A watch of the database did not prove that it is caught up since its start. |
| `AcceleratorHealthAPIServiceUnavailable` | The kube-apiserver marks the `APIService` of the `Incident`s unavailable for 5 minutes. |
| `AcceleratorHealthCacheInconsistent` | A consistency check of the watch cache of the apiserver failed. |

The metrics of the storage have the prefixes `accelerator_health_storage_`, `accelerator_health_mongodb_` and
`accelerator_health_postgresql_`. See [Metrics](METRICS.md#storage).

## Known Limits

- In the database modes, the `IncidentReport`s serve no watch. An exporter can watch them only in the CRD mode. In a
  database mode, an exporter lists them.
- In the database modes, the API has no delete of the `IncidentReport`s. Remove old reports from the database.
- In the CRD mode, no webhook checks the user writes of an `Incident`.
