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
```

| Value | Flag | Description |
| --- | --- | --- |
| `enabled` | `--mongodb-uri-file` | Turn on the MongoDB mode. The flag names the file of the connection string. |
| `uriSecret.name`, `uriSecret.key` | `--mongodb-uri-file` | The Secret with the connection string of MongoDB, and its key. |
| `tlsSecret.name` | `--mongodb-ca-file` | The Secret with the TLS files of MongoDB: `ca.crt`, and `tls.crt` and `tls.key`. Empty for no TLS files. |
| `tlsSecret.clientCertificate` | `--mongodb-cert-file`, `--mongodb-key-file` | True: the Secret has `tls.crt` and `tls.key`, the client certificate of the X.509 authentication. |
| `database` | `--mongodb-database` | The database of the apiserver. |
| `timeout` | `--mongodb-timeout` | The longest time of one operation on MongoDB, also of a transaction with its retries. |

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

Each write is one transaction: it increments the counter, then compares and swaps the object. The apiserver keeps no
history of the objects.

## Metrics

The metrics of the MongoDB client have the prefix `accelerator_health_mongodb_`. See [Metrics](../METRICS.md#mongodb).
