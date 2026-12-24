# Circuit Breakers

## Overview

A circuit breaker stops new quarantines when the quarantine stage quarantines too many nodes. A wrong health check or
a bad driver rollout can make many nodes report failures at the same time. Without a breaker, the pipeline can cordon a
large part of the cluster. Then the workloads of that part stop.

### Why Do You Need This?

- **A bad agent**: a bug in a health check can report a failure on each node.
- **A shared cause**: a failure of a switch or of a storage system can look like a failure of each node.
- **A safe stop**: the breaker stops the new quarantines, and waits for an operator to find the cause.

## How It Works

The circuit breakers are a part of a `PipelinePolicy`. The quarantine stage checks each breaker of each policy before
each new quarantine of a node:

1. A breaker counts all the nodes of the cluster.
2. It counts the cordons in its window. The window moves with the time, and counts each node once.
3. It counts the Incidents whose condition `Quarantined` is `True`.
4. It trips when the cordons in the window reach `maxQuarantinedInWindow`.
5. It also trips when the quarantined Incidents reach `maxQuarantined`. A slow rate can quarantine all the nodes over
   many windows, and this bound stops it.

A breaker has two states, `CLOSED` and `TRIPPED`. A `TRIPPED` breaker stops each new quarantine of the stage. The stage
then sets `Quarantined` to `False` with the reason `InProgress` and the message `Waiting for a circuit breaker`. The
later stages do not start.

A `TRIPPED` breaker does not stop these actions:

- A quarantine that the stage already applied stays, and the stage repairs it.
- The drain, the log collection and the remediation of the quarantined nodes continue.
- The release of a node continues.

The breaker keeps its state in a ConfigMap, so a restart keeps it. Only an operator resets a `TRIPPED` breaker.

### Bounds

Each bound is a number of nodes, or a percentage of the nodes of the cluster. A percentage rounds up. A failed count
is an error, never a count under the bound.

| Bound | Counts | Example |
| --- | --- | --- |
| `maxQuarantinedInWindow` | The cordons of the stage in the window. | `10%`: at most 10 new quarantines in the window on 100 nodes. |
| `maxQuarantined` | The nodes in quarantine at the same time. | `20%`: at most 20 quarantined nodes on 100 nodes. |

### Small Clusters

On a small cluster, a percentage gives few nodes. On a cluster of 8 nodes, `10%` gives 1 node: the breaker trips at
the second new quarantine of the window. Use a number of nodes on a small cluster.

## Configuration

Add the breakers to a `PipelinePolicy`. See [Quarantine Configuration](configuration/quarantine.md#circuit-breakers):

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: PipelinePolicy
metadata:
  name: gpu-nodes
spec:
  circuitBreakers:
  - name: fleet
    window: 5m
    maxQuarantinedInWindow: 10%
    maxQuarantined: 20%
```

| Field | Description |
| --- | --- |
| `name` | The name of the breaker in its ConfigMap, the logs and the metrics. |
| `window` | The window of `maxQuarantinedInWindow`: from `1s` to `24h`. The default is `5m`. |
| `maxQuarantinedInWindow` | The limit of the cordons in the window: a number from 1, or a percentage from `1%` to `100%`. |
| `maxQuarantined` | The limit of the nodes in quarantine at the same time, in the same form. |
| `match` | Not supported yet. A breaker with `match` stops the start of the controller-manager. |

A breaker needs at least one of `maxQuarantinedInWindow` and `maxQuarantined`.

## Monitor the Circuit Breakers

### Check the State in the ConfigMap

Each breaker has the ConfigMap `circuit-breaker-<policy>-<breaker>` in the namespace of the release. The quarantine
controller creates it with the state `CLOSED`. The `PipelinePolicy` owns it:

```bash
kubectl -n kube-accelerator-health-operator get configmap circuit-breaker-gpu-nodes-fleet -o yaml
```

```yaml
data:
  status: CLOSED
  cursor: RESUME
```

### Monitor with Prometheus Metrics

```promql
# The breakers that are TRIPPED
accelerator_health_quarantine_breaker_state{state="TRIPPED"} == 1

# The cordons of the window divided by the threshold, at the last check
accelerator_health_quarantine_breaker_utilization

# The threshold of each breaker in nodes
accelerator_health_quarantine_breaker_threshold_nodes
```

The `PrometheusRule` of the chart has the alert `AcceleratorHealthCircuitBreakerTripped`. See [Metrics](METRICS.md).

## What to Do When a Breaker Trips

A `TRIPPED` breaker tells you that the pipeline quarantined many nodes in a short time. Find the cause before you reset
the breaker.

### Step 1: Find the Quarantined Nodes

```bash
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
kubectl get incidents
```

### Step 2: Find the Cause

For each quarantined node, read its `Incident` and its Node conditions:

```bash
kubectl get incident <node> -o yaml
kubectl describe node <node>
```

Ask these questions:

- Do all the nodes report the same reason and the same agent? A bug in the agent can be the cause.
- Did the failures end by themselves? A short problem of the infrastructure can be the cause.
- Do the failures come from one rack, one zone or one node pool? A shared part can be the cause.

### Step 3: Correct the Cause

- For a failure of the hardware, repair the hardware before you reset the breaker.
- For a bad agent or a bad rule, correct the agent or the `PipelinePolicy`. Then restart the apiserver and the
  controller-manager, so that they read the policy again.
- For a false report, find why the agent reported it.

## Reset a Circuit Breaker

The breaker does not reset by itself. To reset it, do these steps:

1. Set the status in the ConfigMap of the breaker to `CLOSED`:

   ```bash
   kubectl -n kube-accelerator-health-operator patch configmap circuit-breaker-gpu-nodes-fleet \
     --type=merge -p '{"data":{"status":"CLOSED"}}'
   ```

2. Restart the quarantine controller. In the chart, it runs in the controller-manager:

   ```bash
   kubectl -n kube-accelerator-health-operator rollout restart deployment/controller-manager
   ```

The quarantine controller reads the state at its start. After the restart, it quarantines each node whose `Incident`
waits for the breaker. A node whose failure ended during the trip has no open entry, so the stage does not quarantine
it.

These rules apply to the ConfigMap:

- The status must be `CLOSED` or `TRIPPED`. Another value stops the start of the controller-manager. Set it to
  `CLOSED` or `TRIPPED`.
- The cursor must be `RESUME`. Another value stops the start of the controller-manager. Set it to `RESUME`.
- A deleted ConfigMap also resets the breaker: the controller creates it again as `CLOSED` at its start. Prefer the
  patch, so that the reset stays visible.

The reset does not uncordon a node. It only lets the stage quarantine new nodes again.

> [!WARNING]
> Reset a breaker only after you find and correct the cause. Else the breaker can trip again at once, or the pipeline
> can continue to quarantine healthy nodes.

## Best Practices

- Set both bounds. `maxQuarantinedInWindow` stops a burst, and `maxQuarantined` stops a slow growth.
- Start with low bounds, and raise them as your trust in the agents grows.
- Alert on `AcceleratorHealthCircuitBreakerTripped`, and page an operator.
- Keep the breakers in one `PipelinePolicy`. A breaker of each policy stops all the new quarantines.

## Known Limits

- A breaker counts all the nodes of the cluster. It cannot count only the nodes of a pool.
- A node that someone else cordoned before its quarantine needs no patch, so its quarantine does not check the
  breakers.
