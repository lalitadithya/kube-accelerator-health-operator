# Runbook: MongoDB Connection

## Overview

With MongoDB, the apiserver keeps the resources of its database in a MongoDB replica set of your own. These are the
`IncidentReport`s in the history mode, and also the `Incident`s in the database mode. It reads and writes on the
primary, with the read concern and the write concern `majority`. The writes commit in groups, one transaction for each
group, and each watch is a change stream. When the apiserver cannot reach MongoDB, it fails its start, or its replicas
are not ready.

## Symptoms

- The apiserver pods restart, or they are not ready.
- The metrics of [Datastore Connection](datastore-connection.md) show a symptom.
- The log of the apiserver has `failed to connect to MongoDB` or `server selection error`.

## Procedure

### 1. Read the Error

```bash
kubectl -n kube-accelerator-health-operator logs deployment/apiserver | grep -i mongodb
```

| Error | Cause | What to do |
| --- | --- | --- |
| `server selection error` | No member of the replica set answers, or no member is the primary. | Check the replica set. |
| `certificate` or `x509` | The CA of `tlsSecret` does not sign the server certificate, or a certificate expired. | Renew the certificate, or correct the Secret. |
| `Authentication failed` | The user, the password or the client certificate is wrong. | Correct the Secret, or create the user. |
| `not authorized` | The user lacks the role `readWrite` on the database, or the action `changeStream`. | Grant the role. |
| `failed to run collMod to set the retention` | The retention changed, and the user lacks the action `collMod`. | Grant the action, or set the retention in the TTL index. See [The User](../configuration/mongodb-store.md#the-user). |
| `Transaction numbers are only allowed on a replica set member` | The server is not a replica set. | Use a replica set. |

### 2. Check the Replica Set

From a pod of MongoDB, check that the replica set has a primary:

```javascript
rs.status().members.map(member => ({name: member.name, state: member.stateStr, health: member.health}))
```

A replica set with no majority has no primary. Then the writes of the apiserver fail until a primary returns.

### 3. Check the Connection String and the TLS Files

Do not print the whole connection string: it can hold a password. Check that the Secret has the key of
`apiserver.mongodb.uriSecret.key`, `uri` by default. Then print only the hosts and the replica set:

```bash
kubectl -n kube-accelerator-health-operator get secret <uriSecret> -o json | jq -r '.data | keys[]'
kubectl -n kube-accelerator-health-operator get secret <uriSecret> -o jsonpath='{.data.uri}' | base64 -d |
  sed -E 's#^mongodb(\+srv)?://([^/]*@)?([^/?]*).*#\3#'
kubectl -n kube-accelerator-health-operator get secret <uriSecret> -o jsonpath='{.data.uri}' | base64 -d |
  grep -o 'replicaSet=[^&]*'
kubectl -n kube-accelerator-health-operator get secret <tlsSecret> -o jsonpath='{.data.ca\.crt}' | base64 -d |
  openssl x509 -noout -subject -enddate
```

The connection string names each member and the replica set. With a client certificate, it has no user. See
[MongoDB Store Configuration](../configuration/mongodb-store.md).

### 4. Check the Capacity

The metrics of the client show a full pool and slow commands:

```promql
histogram_quantile(0.99, sum by (le, command) (rate(accelerator_health_mongodb_command_duration_seconds_bucket[5m])))
sum by (reason) (rate(accelerator_health_mongodb_pool_checkout_failures_total[5m]))
```

A full disk, a low limit of open files, or a slow volume of MongoDB slows each write. Check the MongoDB server.

### 5. Check the Result

```bash
kubectl -n kube-accelerator-health-operator get pods -l app.kubernetes.io/component=apiserver
kubectl get incidents
```
