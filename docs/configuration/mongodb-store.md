# MongoDB Store Configuration

## Overview

In the MongoDB mode, the apiserver keeps the `Incident`s and the `IncidentReport`s in a MongoDB database of your own.
This document describes the values and the flags of the mode. See [Storage Modes](../external-datastore.md) for how the
database modes work.

## Requirements

- A replica set of MongoDB 8.0 or later. The apiserver uses transactions and change streams.
- A user with the role `readWrite` on the database of the apiserver, with the action `changeStream`. A change of the
  retention also needs the action `collMod`. See [The User](#the-user).
- A change stream for each watch: one for the watch cache of the `Incident`s, and one for each watch of the
  `IncidentReport`s. Each replica serves at most `apiserver.history.maxWatches` watches of the reports.
- A network path from the apiserver pods to each member of the replica set.

The chart has no MongoDB server, because the server has the SSPL license.

### The User

The least rights of the user are the role `readWrite` and the action `collMod` on the database of the apiserver. The
role `readWrite` has the action `changeStream`. Give both in a custom role:

```javascript
const database = db.getSiblingDB("accelerator-health")
database.createRole({
  role: "acceleratorHealthApiserver",
  privileges: [{resource: {db: "accelerator-health", collection: ""}, actions: ["collMod"]}],
  roles: [{role: "readWrite", db: "accelerator-health"}],
})
database.createUser({user: "accelerator-health", pwd: passwordPrompt(), roles: ["acceleratorHealthApiserver"]})
```

The apiserver uses `collMod` only at a start after a change of `apiserver.history.retention`. With `readWrite` alone,
that start fails with the error `failed to run collMod to set the retention ... (Unauthorized)`. Then grant the action
`collMod`, or let a database operator set the retention in the TTL index, here 2 weeks in seconds:

```javascript
db.getSiblingDB("accelerator-health").runCommand({
  collMod: "incidentreports_objects",
  index: {name: "createdAt_ttl", expireAfterSeconds: 1209600},
})
```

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
    startTimeoutSeconds: 120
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
| `startTimeoutSeconds` | `--mongodb-start-timeout` | The longest time of the pings of the primary at the start of a replica, in seconds. |
| `groupCommit.maxWrites` | `--mongodb-group-max-writes` | The most writes of one group. |
| `groupCommit.maxBytes` | `--mongodb-group-max-bytes` | The most bytes of the values of one group. The first write of a group always goes in. |

Use one database mode at a time. The chart refuses both modes.

### The Connection String

The connection string comes from a file, because it can hold a password. It names the hosts and the replica set:

```text
mongodb://accelerator-health:<password>@mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/?replicaSet=rs0&tls=true&authSource=accelerator-health
```

With a password, `authSource` names the database where `createUser` made the user: here `accelerator-health`. With
no `authSource` and no database in the path, the driver looks for the user in `admin`, and the login fails. The X.509
authentication does not use `authSource`: the apiserver sets the database `$external`.

The apiserver reads and writes on the primary, with the read concern and the write concern `majority`.

### The Start

At its start, the apiserver pings the primary. After a failed ping, it pings again each second for up to
`startTimeoutSeconds`, and it logs each failed ping. Then the start stops with the last error. Thus a MongoDB that
starts, or elects a primary, at the same time as the apiserver does not stop the start. The `startupProbe` of the
chart waits for this time, and for `apiserver.startupSeconds` more.

### TLS and the X.509 Authentication

The Secret of `tlsSecret.name` holds the CA of the server certificate in `ca.crt`. With `tls.crt` and `tls.key`, the
apiserver sends this client certificate, and uses the X.509 authentication. It loads the certificate again when it
changes.

With a client certificate, the connection string must have no user. Remove the user and the password from the
connection string. Create the user of the subject of the certificate in the database `$external`:

```javascript
db.getSiblingDB("$external").createUser({
  user: "CN=apiserver,OU=accelerator-health,O=example",
  roles: [{role: "acceleratorHealthApiserver", db: "accelerator-health"}],
})
```

With `clientCertificate: false`, the Secret needs only `ca.crt`, and the connection string has the user and the
password.

### Rotate the Password

The apiserver reads the connection string only at its start. A new connection string in the Secret changes the
mounted file, but each replica keeps the old password. Thus rotate the password in these steps:

1. Create a second user with the same role, and keep the old user:

   ```javascript
   db.getSiblingDB("accelerator-health").createUser({
     user: "accelerator-health-2",
     pwd: passwordPrompt(),
     roles: ["acceleratorHealthApiserver"],
   })
   ```

2. Write the connection string of the new user into a file with an editor, and replace the Secret:

   ```bash
   chmod 600 mongodb-uri
   kubectl -n kube-accelerator-health-operator create secret generic mongodb-uri --from-file=uri=mongodb-uri \
     --dry-run=client -o yaml | kubectl replace -f -
   rm mongodb-uri
   ```

3. Restart the apiserver, and wait until each new replica is ready. A replica is ready only after it reads MongoDB:

   ```bash
   kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver
   kubectl -n kube-accelerator-health-operator rollout status deployment/apiserver
   ```

4. Remove the old user only after the rollout ends:

   ```javascript
   db.getSiblingDB("accelerator-health").dropUser("accelerator-health")
   ```

A client certificate of the X.509 authentication needs no restart: the apiserver loads it again when it changes. A
certificate with a new subject needs the user of that subject in `$external` first.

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

The apiserver keeps no old revisions of the objects. It reads an older revision only at a cluster time of exactly its
state. No snapshot holds a revision inside a group, so an exact read there gets `410 Gone`.

### The Retention of the History

The collection of the `IncidentReport`s, `incidentreports_objects`, has the TTL index `createdAt_ttl`. The apiserver
sets the field `createdAt` of each report at its create: a BSON date of the clock of the apiserver, outside the object.
The TTL monitor of MongoDB deletes a report when `createdAt` is older than `expireAfterSeconds`, the retention
`apiserver.history.retention`. The monitor runs each 60 seconds, and later when MongoDB is busy.

At its start, the apiserver creates the index. When the index has another retention, the apiserver sets the new one with
`collMod`. See [The User](#the-user).

The change stream of the reports drops the deletes of the TTL monitor. Thus a delete sends no event to a watch, and a
client sees it when it lists again. The gauge `accelerator_health_mongodb_oldest_entry_age_seconds` gives the age of the
oldest report each minute. When it stays some minutes above the retention, the TTL monitor is behind.

## Metrics

The metrics of the MongoDB client have the prefix `accelerator_health_mongodb_`. See [Metrics](../METRICS.md#mongodb).
