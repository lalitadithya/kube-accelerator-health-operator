# MongoDB Store Configuration

## Overview

In the MongoDB mode, the apiserver keeps the `Incident`s and the `IncidentReport`s in a MongoDB database of your own.
This document describes the values and the flags of the mode. See [Storage Modes](../external-datastore.md) for how the
database modes work.

## Requirements

- A replica set of MongoDB 8.0 or later. The apiserver uses transactions and change streams.
- A user with the role `readWrite` on the database of the apiserver, with the action `changeStream`.
- A change stream for each watch: one for the watch cache of the `Incident`s, and one for each watch of the
  `IncidentReport`s. Each replica serves at most `apiserver.history.maxWatches` watches of the reports.
- A network path from the apiserver pods to each member of the replica set.

The chart has no MongoDB server, because the server has the SSPL license.

## Configuration Reference

```yaml
apiserver:
  mongodb:
    enabled: true
    uriSecret:
      name: mongodb-uri
      key: uri
    tlsSecret:
      name: mongodb-tls
      clientCertificate: true
    database: accelerator-health
    timeout: 10s
    groupCommit:
      maxWrites: 256
      maxBytes: 1572864
```

| Value | Flag | Description |
| --- | --- | --- |
| `enabled` | `--mongodb-uri-file` | Turn on the MongoDB mode. The flag names the file of the connection string. |
| `uriSecret.name`, `uriSecret.key` | `--mongodb-uri-file` | The Secret with the connection string of MongoDB, and its key. |
| `tlsSecret.name` | `--mongodb-ca-file` | The Secret with the TLS files of MongoDB: `ca.crt`, and `tls.crt` and `tls.key`. Empty for no TLS files. |
| `tlsSecret.clientCertificate` | `--mongodb-cert-file`, `--mongodb-key-file` | True: the Secret has `tls.crt` and `tls.key`, the client certificate of the X.509 authentication. |
| `database` | `--mongodb-database` | The database of the apiserver. |
| `timeout` | `--mongodb-timeout` | The longest time of one operation on MongoDB, and of a write with its wait for its group. |
| `groupCommit.maxWrites` | `--mongodb-group-max-writes` | The most writes of one group. |
| `groupCommit.maxBytes` | `--mongodb-group-max-bytes` | The most bytes of the values of one group. The first write of a group always goes in. |

Use one database mode at a time. The chart refuses both modes.

### The Connection String

The connection string comes from a file, because it can hold a password. It names the hosts and the replica set:

```text
mongodb://accelerator-health:<password>@mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/?replicaSet=rs0&tls=true
```

The apiserver reads and writes on the primary, with the read concern and the write concern `majority`.

### TLS and the X.509 Authentication

The Secret of `tlsSecret.name` holds the CA of the server certificate in `ca.crt`. With `tls.crt` and `tls.key`, the
apiserver sends this client certificate, and uses the X.509 authentication. It loads the certificate again when it
changes.

With a client certificate, the connection string must have no user. Remove the user and the password from the
connection string. Create the user of the subject of the certificate in the database `$external`:

```javascript
db.getSiblingDB("$external").createUser({
  user: "CN=apiserver,OU=accelerator-health,O=example",
  roles: [{role: "readWrite", db: "accelerator-health"}],
})
```

With `clientCertificate: false`, the Secret needs only `ca.crt`, and the connection string has the user and the
password.

## The Data

Each resource has two collections in the database of the apiserver:

| Collection | Content |
| --- | --- |
| `<resource>_meta` | The revision counter of the resource. |
| `<resource>_objects` | The current object of each key. |

The writes of a resource that wait in a replica commit in groups. Each group is one transaction: it reads the objects
of its keys, checks each write in order, increments the counter once, and writes the objects. Thus the revisions stay
dense and in commit order. A transient error, such as a write conflict with another replica, runs the group again.

A majority of the replica set holds the data that a transaction read only after its commit. Thus each write gets its
answer after the commit of its group, also a conflict. A group with no write to commit also commits.

The apiserver keeps no history of the objects. It reads an older revision only at a cluster time of exactly its
state. No snapshot holds a revision inside a group, so an exact read there gets `410 Gone`.

## Metrics

The metrics of the MongoDB client have the prefix `accelerator_health_mongodb_`. See [Metrics](../METRICS.md#mongodb).
