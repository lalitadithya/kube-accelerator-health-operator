# MongoDB Store Configuration

## Overview

With MongoDB, the apiserver keeps the `Incident`s, the `IncidentReport`s, or both, in a MongoDB database of your own.
`apiserver.incidents.storage` and `apiserver.history.storage` place each resource. This document describes the values
and the flags of MongoDB. See [Storage Modes](../external-datastore.md) for how the modes work.

## Requirements

- A replica set of MongoDB 8.0 or later, or a `mongos` of a sharded cluster. The apiserver uses transactions and change
  streams, so a standalone server stops its start.
- A user with the role `readWrite` on the database of the apiserver, with the action `changeStream`. A change of the
  retention also needs the action `collMod`. See [The User](#the-user).
- A change stream for each watch: one for the watch cache of the `Incident`s, and one for each watch of the
  `IncidentReport`s. Each replica serves at most `apiserver.history.maxWatches` watches of the reports.
- A network path from the apiserver pods to each member of the replica set.
- A cache size for each member: the flag `--wiredTigerCacheSizeGB` of `mongod`. See
  [The Cache of Each Member](#the-cache-of-each-member).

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

### The Cache of Each Member

Set the cache of WiredTiger of each member of the replica set, such as 8 GB:

```text
mongod --replSet rs0 --wiredTigerCacheSizeGB 8
```

With no flag, the cache of a member is half of the memory, less 1 GB, and the member uses memory up to that size. A
measurement of the MongoDB mode with the default cache found 12.8 to 13.9 GiB in each member at the highest rates. With
a cache of 8 GB, each member held 7.3 to 7.9 GiB. Up to 1,000 `Report` calls a second, the latency changed by less
than 10%, or fell. Give each member the memory of its cache plus about 0.5 GiB.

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
| `enabled` | `--mongodb-uri-file` | Use MongoDB as the database of the apiserver. The flag names the file of the connection string. |
| `uriSecret.name`, `uriSecret.key` | `--mongodb-uri-file` | The Secret with the connection string of MongoDB, and its key. |
| `tlsSecret.name` | `--mongodb-ca-file` | The Secret with the TLS files of MongoDB: `ca.crt`, and `tls.crt` and `tls.key`. Empty for no TLS files. |
| `tlsSecret.clientCertificate` | `--mongodb-cert-file`, `--mongodb-key-file` | True: the Secret has `tls.crt` and `tls.key`, the client certificate of the X.509 authentication. |
| `database` | `--mongodb-database` | The database of the apiserver. |
| `timeout` | `--mongodb-timeout` | The longest time of one operation on MongoDB, and of a write with its wait for its group. |
| `startTimeoutSeconds` | `--mongodb-start-timeout` | The longest time of the pings of the primary at the start of a replica, in seconds. |
| `groupCommit.maxWrites` | `--mongodb-group-max-writes` | The most writes of one group. |
| `groupCommit.maxBytes` | `--mongodb-group-max-bytes` | The most bytes of the values of one group. The first write of a group always goes in. |

Use one database at a time. The chart refuses both databases. A database needs `apiserver.incidents.storage: database`,
or `apiserver.history.storage: database`, or both. In the history mode, the database has only the collections of the
`IncidentReport`s.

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
| `<resource>_meta` | The revision counter of the resource, and the slots: the cluster times of the revisions at the edges of the groups. |
| `<resource>_objects` | The current object of each key. |

The writes of a resource that wait in a replica commit in groups. Each group is one transaction: it reads the objects
of its keys, checks each write in order, increments the counter once, and writes the objects. Thus the revisions stay
dense and in commit order. A transient error, such as a write conflict with another replica, runs the group again.

A majority of the replica set holds the data that a transaction read only after its commit. Thus each write gets its
answer after the commit of its group, also a conflict. A group with no write to commit also commits.

The apiserver keeps no old revisions of the objects. It reads an older revision only at a cluster time of exactly its
state. No snapshot holds a revision inside a group, so an exact read there gets `410 Gone`. After each commit, one
update of the document of the slots records the cluster times of the states before and after the group. No
transaction writes that document, so a record never makes a group run again.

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

## The Lock of the Groups

Each apiserver replica commits the writes of a resource in groups. Each group increments the revision counter of the
resource in its transaction. With several replicas and many writes, the groups of the replicas conflict on the
counter, and MongoDB aborts all but one. The metric `accelerator_health_mongodb_transaction_retries_total` counts the
groups that run again.

The lock in Valkey lets the groups of a resource take turns across the replicas. A group takes the lock before its
transaction, and releases it after the majority commit. The lock is off by default. Turn it on for a high write rate
on several replicas.

A measurement ran with 4 replicas, a CPU limit of 4 cores, the history on, and a cache of 8 GB in each member. It held
1,600 `Report` calls a second with the lock, and 1,400 with no lock. With no lock, 34% to 44% of the transactions
aborted from 1,200 calls a second on. With the lock, no transaction aborted up to 1,400 calls a second. But from 100 to
1,400 calls a second, the lock added 31 to 58 ms to the median time of a call.

At a CPU limit of 2 cores, the measurement held 1,000 calls a second with the lock and with no lock. The test ran on
one host, and one disk kept the data of the three members. This shared disk bounds these rates. The disk was slower in
the top steps with no lock, so the order of the two rates is not certain.

```yaml
apiserver:
  mongodb:
    lock:
      address: valkey.valkey.svc:6379
      ttl: 1s
      passwordSecret:
        name: valkey-password
        key: password
      tlsSecret:
        name: valkey-ca
```

| Value | Flag | Description |
| --- | --- | --- |
| `lock.address` | `--valkey-address` | The host and the port of Valkey. Empty for no lock. |
| `lock.ttl` | `--valkey-lock-ttl` | The longest hold of the lock. Valkey then frees it. |
| `lock.passwordSecret.name`, `lock.passwordSecret.key` | `--valkey-password-file` | The Secret with the password of Valkey, and its key. A lock needs it. |
| `lock.tlsSecret.name` | `--valkey-ca-file` | The Secret with the CA certificate of Valkey in `ca.crt`. With it, the apiserver connects with TLS. Empty for no TLS. |

The Valkey of the lock has these requirements:

- One Valkey 7.2 or later that each apiserver pod can reach. The lock keeps no data that must persist, so Valkey needs
  no persistence and no replica.
- A password with `requirepass`. The apiserver sends it with `AUTH` as the user `default`.
- With TLS, a server certificate for the host of `lock.address`. The apiserver sends no client certificate.
- The keys start with `kube-accelerator-health/group-lock/<database>/`. Two releases with two databases can share one
  Valkey.

The lock is best effort. The counter stays in the transaction of each group. Thus two groups that hold the lock at one
time get only a conflict and a run again, never a wrong revision.

When Valkey does not answer a command in 200 ms, or a wait in the queue in 350 ms, the group commits with no lock. So
does an error of Valkey. Then the replica sends no command to Valkey for 1 second, and its groups commit with no lock
in that time. Thus a Valkey that hangs makes the groups of each replica wait up to 200 ms or 350 ms once a second.

The timeout of a command is two periods of the CPU quota of a pod, of 100 ms each. Thus an answer that waits for the
CPU in a throttled apiserver pod does not stop the lock for 1 second. A wrong password or CA stops the start of the
apiserver, with an error that names the cause. A Valkey that does not answer at the start does not stop it: each group
commits with no lock until Valkey answers, and the log of the apiserver names the error.

The apiserver reads the password and the CA at its start: after a change, restart the apiserver pods. See
[The Lock of the Groups in Valkey](../runbooks/valkey-lock.md) for an outage.

## Metrics

The metrics of the MongoDB client have the prefix `accelerator_health_mongodb_`. See [Metrics](../METRICS.md#mongodb).
