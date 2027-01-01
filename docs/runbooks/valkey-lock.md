# Runbook: The Lock of the Groups in Valkey

## Overview

With MongoDB and `apiserver.mongodb.lock.address`, the groups of writes of each resource take a lock in Valkey.
Thus the apiserver replicas take turns on the revision counter. See
[The Lock of the Groups](../configuration/mongodb-store.md#the-lock-of-the-groups).

The lock is best effort. When Valkey does not answer, each group commits with no lock. The writes go on, and no
revision is wrong. But the groups of the replicas conflict on the counter again, so the writes are slower at a high
rate.

## Symptoms

- The apiserver pods do not start, and their log has `failed to connect to Valkey` with `WRONGPASS`, `NOAUTH`,
  `NOPERM` or a certificate error. The start stops on a wrong password or CA. See the table of the checks.
- The counter `accelerator_health_storage_lock_fallbacks_total` grows:

  ```promql
  sum by (pod, resource) (rate(accelerator_health_storage_lock_fallbacks_total[5m]))
  ```

- The log of the apiserver has the line `Failed to take the lock of a group in Valkey`, about once a second for each
  replica.
- The groups run again more often:

  ```promql
  sum by (resource) (rate(accelerator_health_mongodb_transaction_retries_total[5m]))
  ```

## Checks

1. The error in the log names the cause:

   ```bash
   kubectl -n kube-accelerator-health-operator logs -l app.kubernetes.io/component=apiserver --prefix --tail=-1 | grep 'lock of a group in Valkey'
   ```

   | Error | Cause |
   | --- | --- |
   | `context deadline exceeded`, `i/o timeout` | Valkey did not answer a command in 200 ms, or a wait in the queue in 350 ms: it is down, paused or busy, the network is slow, or the CPU quota throttles the apiserver pod. |
   | `connection refused`, `no such host` | The address of `lock.address` is wrong, or Valkey does not run. |
   | `WRONGPASS`, `NOAUTH` | The password of `lock.passwordSecret` is not the password of Valkey. |
   | `x509`, `tls` | The CA of `lock.tlsSecret` does not sign the certificate of Valkey, or Valkey does not use TLS. |

2. Check that Valkey runs and answers. Use the namespace of your Valkey. Type its password only at the prompt, so that
   no command line, history or log keeps it:

   ```bash
   kubectl -n valkey exec -it deploy/valkey -- valkey-cli --askpass ping
   ```

3. Check the latency of Valkey. A command that waits more than 200 ms falls back:

   ```bash
   kubectl -n valkey exec -it deploy/valkey -- valkey-cli --askpass --latency-history -i 5
   ```

## Fix

- Start Valkey again, or fix its address. Valkey keeps only locks and queues, so it needs no data after a restart.
  Each replica takes the lock again 1 second after its last error.
- To change the password, change it in Valkey and in the Secret, and then restart the apiserver pods:

  ```bash
  kubectl -n kube-accelerator-health-operator rollout restart deployment apiserver
  ```

- To turn the lock off, set `apiserver.mongodb.lock.address` to an empty value, and upgrade the release.

## Expired Holds

The counter `accelerator_health_storage_lock_expired_total` counts the holds that the TTL ended. Another group could
then start in the hold. The writes stay correct, but the groups conflict. A hold includes the majority commit, so a
slow majority, such as a slow disk of a member, makes holds long. Compare the holds with `lock.ttl`:

```promql
histogram_quantile(0.99, sum by (le, resource) (rate(accelerator_health_storage_lock_hold_seconds_bucket[5m])))
```

Fix the slow majority first. Raise `lock.ttl` only when long holds are normal for your replica set. A longer TTL makes
the groups wait longer after a replica stops in a hold.
