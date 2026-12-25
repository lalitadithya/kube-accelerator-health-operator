# Runbook: MongoDB Connection

## Overview

In the MongoDB mode, the apiserver keeps the `Incident`s and the `IncidentReport`s in a MongoDB replica set of your
own. It reads and writes on the primary, with the read concern and the write concern `majority`. The writes commit in
groups, one transaction for each group, and each watch is a change stream. When the apiserver cannot reach MongoDB,
it fails its start, or its replicas are not ready.

## Symptoms

- The apiserver pods restart, or they are not ready.
- The alerts of [Datastore Connection](datastore-connection.md) fire.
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
| `Transaction numbers are only allowed on a replica set member` | The server is not a replica set. | Use a replica set. |

### 2. Check the Replica Set

From a pod of MongoDB, check that the replica set has a primary:

```javascript
rs.status().members.map(member => ({name: member.name, state: member.stateStr, health: member.health}))
```

A replica set with no majority has no primary. Then the writes of the apiserver fail until a primary returns.

### 3. Check the Connection String and the TLS Files

```bash
kubectl -n kube-accelerator-health-operator get secret <uriSecret> -o jsonpath='{.data.uri}' | base64 -d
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
