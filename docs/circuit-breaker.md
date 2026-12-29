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

Each rule of a `PipelinePolicy` can have a circuit breaker in `circuitBreaker`, next to its stage sections. The breaker
of a rule counts only the quarantines that its rule decides: the rule of the quarantine plan. The `Incident` keeps this
rule in `status.quarantine.rule`, and its policy in `status.quarantine.policy`.

The quarantine stage asks the breaker of the rule before each new quarantine of a node. This includes a node that
already has the parts of the quarantine, such as the cordon of an operator. The breaker counts the node once:

1. A breaker counts the nodes of its pool: the nodes that its rule can match. See [Pools](#pools).
2. It counts the new quarantines in its window. The window moves with the time, and counts each node once.
3. It counts the nodes whose quarantine holds.
4. It trips when the new quarantine would pass `maxQuarantinedInWindow`.
5. It also trips when the new quarantine would pass `maxQuarantined`. A slow rate can quarantine all the nodes over
   many windows, and this bound stops it.

The breakers count a node before its patch. A patch that fails keeps the count, and the retry of the node does not count
it again.

The chart runs 64 passes of the quarantine stage at the same time. The breakers admit one new quarantine at a time. Near
a bound, the order of the passes decides which nodes the breaker admits. The order of the reports does not.

A breaker has two states, `CLOSED` and `TRIPPED`. A policy is `TRIPPED` when the breaker of one of its rules is
`TRIPPED`. Then all the work of the policy pauses, also the work of its rules with no breaker:

- Each new quarantine waits. `Quarantined` is `False` with the reason `InProgress` and the message
  `Waiting for a circuit breaker`.
- A quarantine that holds stays as it is. The stage does not repair, grow or release it, and `Quarantined` stays
  `True`. Thus the counts stay true for the reset.
- The drain, the log collection and the remediation of the policy wait. Each of these stages checks the breakers of
  the policy of its own rule. When its work runs, or when the `Incident` changed, its condition gets the reason
  `InProgress` and the message `Waiting for a circuit breaker`.
- A stage whose work ended keeps its condition. A trip does not change a result.

NVSentinel also stops the quarantines and the releases of its fault-quarantine while its breaker is `TRIPPED`. Its
drain and its remediation do not check the breaker. Here they pause too.

The breaker keeps its state in a ConfigMap, so a restart keeps it. Only an operator resets a `TRIPPED` breaker.

### The Start of the Leader

The replica that becomes the leader loads the breakers before the stages start their work:

1. It reads the state of each breaker from its ConfigMap. It creates a ConfigMap that does not exist, with each breaker
   `CLOSED`. It never writes over a stored state.
2. It counts the nodes of each pool from the cache of the Nodes, and waits for the first list.
3. It lists the `Incidents`, and counts again the nodes whose quarantine holds, for `maxQuarantined`. A quarantine
   counts in the breaker of the rule in its status.
4. Each window starts empty, as in NVSentinel. Only the new quarantines after the start fill it.

Until the load ends, the stages wait. A failed load stops the controller-manager, and its pod starts again.

Thus a restart keeps the states and the count of the quarantines that hold. But after each restart,
`maxQuarantinedInWindow` allows its full count again. Set `maxQuarantined` to limit the total.

### Bounds

Each bound is a number of nodes, or a percentage of the nodes of the pool. A percentage rounds up. A failed count is an
error, never a count under the bound.

| Bound | Counts | Example |
| --- | --- | --- |
| `maxQuarantinedInWindow` | The new quarantines of the rule in the window. | `10%`: at most 10 new quarantines in the window on 100 nodes. |
| `maxQuarantined` | The nodes in quarantine at the same time. | `20%`: at most 20 quarantined nodes on 100 nodes. |

### Pools

The pool of a breaker is the nodes that the Node rules of the match of its rule select. An `Incident` rule of the match
counts as a match, because a node with no `Incident` can get one later:

- With `all`, the pool has the nodes that each Node rule of the list selects.
- With `any`, the pool has all the nodes when the list has an `Incident` rule. Else it has the nodes that a Node rule
  of the list selects.
- A rule with no Node rule has all the nodes in its pool.

A cluster can have accelerator nodes and other nodes. A rule with no Node rule counts all the nodes. Then a percentage
can allow a quarantine of each accelerator node. Give the rule a Node rule for the accelerator nodes, so that its
breaker counts and limits only these nodes:

```yaml
  rules:
  - name: accelerators
    match:
      all:
      - kind: Incident
        expression: "incident.type == 'DeviceFailed'"
      - kind: Node
        expression: "'example.com/accelerator' in node.metadata.labels"
    quarantine:
      enabled: true
      cordon: {}
    circuitBreaker:
      enabled: true
      maxQuarantinedInWindow: 10%
      maxQuarantined: 20%
```

The controller counts the nodes of each pool from the cache of the Nodes. A change of a label can move a node into a
pool or out of it, and the count follows.

A Node rule can fail on a node, such as at a read of a label that the node does not have. Then the count is unknown,
and each new quarantine of the rule fails with an error. The pass writes the error into the message of `Quarantined`,
which is `False` with the reason `InProgress`. A `Warning` Event with the reason `QuarantinePassFailed` on the
`Incident` also gives the error. The log of the controller-manager names the node. Use `in` or `has()` for a label that
some nodes do not have.

### One Breaker for Each Rule

The breakers count each rule apart. Two rules can match the same nodes, such as one rule for each type of failure.
Then a failure of the whole fleet can quarantine up to the sum of the limits of the two breakers. For one limit on a
pool of nodes, write one rule with a quarantine section for that pool. Give the other rules of the pool no quarantine
section.

### Small Clusters

On a small cluster, a percentage gives few nodes. On a cluster of 8 nodes, `10%` gives 1 node: the breaker trips at
the second new quarantine of the window. Use a number of nodes on a small cluster.

## Configuration

Add a breaker to each rule of a `PipelinePolicy` that quarantines nodes. See
[Quarantine Configuration](configuration/quarantine.md#circuit-breakers):

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: PipelinePolicy
metadata:
  name: gpu-nodes
spec:
  rules:
  - name: gpu-failures
    match:
      all:
      - kind: Incident
        expression: "incident.type == 'DeviceFailed'"
    quarantine:
      enabled: true
      cordon: {}
    circuitBreaker:
      enabled: true
      window: 5m
      maxQuarantinedInWindow: 10%
      maxQuarantined: 20%
```

| Field | Description |
| --- | --- |
| `enabled` | `true` gives the rule a breaker. With `false`, or with no `circuitBreaker`, the rule has no breaker. |
| `window` | The window of `maxQuarantinedInWindow`: from `1s` to `10m`. The default is `5m`. |
| `maxQuarantinedInWindow` | The limit of the new quarantines in the window: a number from 1, or a percentage from `1%` to `100%`. |
| `maxQuarantined` | The limit of the nodes in quarantine at the same time, in the same form. |

An enabled breaker needs at least one of `maxQuarantinedInWindow` and `maxQuarantined`, and an enabled quarantine
section in its rule. A disabled breaker sets neither bound. The name of the rule names the breaker in the ConfigMap of
its policy, the logs and the metrics.

## Monitor the Circuit Breakers

### Check the State in the ConfigMap

Each policy with breakers has one ConfigMap with the name of the policy, in the namespace of the release. The ConfigMap
has the label `accelerator-health.node.x-k8s.io/circuit-breaker: "true"`, and the `PipelinePolicy` owns it. It keeps
only the state of the breaker of each rule, in the key `<rule>.state`:

```bash
kubectl -n kube-accelerator-health-operator get configmap gpu-nodes -o yaml
```

```yaml
metadata:
  labels:
    accelerator-health.node.x-k8s.io/circuit-breaker: "true"
data:
  gpu-failures.state: CLOSED
```

The controller writes the ConfigMap only when it creates it, and when a breaker trips. The counts stay in the memory of
the leader.

A ConfigMap can have the name of a policy, but not the label or not the policy as owner. Then the start of the
controller-manager stops, and the controller does not write to that ConfigMap. Rename the policy, or move the other
ConfigMap.

### Monitor with Prometheus Metrics

```promql
# The breakers that are TRIPPED
accelerator_health_quarantine_breaker_state{state="TRIPPED"} == 1

# The new quarantines of the window divided by the number of the nodes of the pool
accelerator_health_quarantine_breaker_utilization

# The share of the window bound that the new quarantines use
accelerator_health_quarantine_breaker_utilization * accelerator_health_quarantine_breaker_nodes
  / ignoring (bound) accelerator_health_quarantine_breaker_threshold_nodes

# The share of maxQuarantined that the quarantines use
accelerator_health_quarantine_breaker_quarantined_nodes
  / accelerator_health_quarantine_breaker_quarantined_threshold_nodes
```

The label `breaker` of the gauges is the name of the rule. The gauges hold the values of the last check of a breaker:
the last new quarantine of its rule. After an admission, the utilization includes the admitted node. The label `bound`
of the window bound is `fleetSize` when `maxQuarantinedInWindow` is more than the number of the nodes of the pool.

The `PrometheusRule` of the chart has the alert `AcceleratorHealthCircuitBreakerTripped`. Its description gives the
reset steps. See [Metrics](METRICS.md) and the [runbook](runbooks/circuit-breaker.md).

## What to Do When a Breaker Trips

A `TRIPPED` breaker tells you that the pipeline quarantined many nodes in a short time. Find the cause before you reset
the breaker.

### Step 1: Find the Quarantined Nodes

```bash
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
kubectl get incidents
```

The column of the state label needs the flag `--incident-node-state-label` of the incident controller.

### Step 2: Find the Cause

For each quarantined node, read its `Incident`, and its Node conditions with `--incident-node-conditions`:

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

1. Set the state of the `TRIPPED` breaker in the ConfigMap of its policy to `CLOSED`:

   ```bash
   kubectl -n kube-accelerator-health-operator patch configmap gpu-nodes \
     --type=merge -p '{"data":{"gpu-failures.state":"CLOSED"}}'
   ```

2. Restart the controller-manager:

   ```bash
   kubectl -n kube-accelerator-health-operator rollout restart deployment/controller-manager
   ```

After the restart, the paused work of the policy goes on. Each window starts empty. Thus the stage quarantines the
nodes that wait at once, up to `maxQuarantinedInWindow`. The quarantines that hold still count for `maxQuarantined`.
The next new quarantine above a bound trips the breaker again. A node whose failure ended during the trip has no open
entry, so the stage does not quarantine it.

These rules apply to the ConfigMap:

- The state must be `CLOSED` or `TRIPPED`. Another value stops the start of the controller-manager.
- A breaker with no state in the ConfigMap starts `CLOSED`.
- A deleted ConfigMap also resets the breakers: the leader creates it again with each breaker `CLOSED`. Prefer the
  patch, so that the reset stays visible.
- Restart the controller-manager after each change of a state. Before the restart, the controller keeps the states
  of its memory. It does not write over the change.

The reset does not uncordon a node. It only lets the stage quarantine new nodes again.

> [!WARNING]
> Reset a breaker only after you find and correct the cause. Else the breaker can trip again at once, or the pipeline
> can continue to quarantine healthy nodes.

## Best Practices

- Set both bounds. `maxQuarantinedInWindow` stops a burst, and `maxQuarantined` stops a slow growth.
- Set `maxQuarantined` to limit the total. After each restart, a window allows its full count again.
- Start with low bounds, and raise them as your trust in the agents grows.
- Alert on `AcceleratorHealthCircuitBreakerTripped`, and page an operator.
- Give a breaker to each rule that quarantines nodes. A breaker counts only the quarantines of its rule.
- In a cluster with other nodes, give the rule a Node rule for the accelerator nodes. Else a percentage counts all the
  nodes.

## Known Limits

- The window is at most `10m`. After a quiet time, the first check moves the window, and a long window makes this
  check slow. Each stage of each policy waits for the check.
- `maxQuarantined` counts the `Incident`s whose quarantine holds, not the cordoned nodes. A deleted `Incident` frees
  its slot, and its node stays cordoned. See the [runbook](runbooks/circuit-breaker.md).
- Each window starts empty at the start of the leader: a restart, a change of the leader or a reset. Only
  `maxQuarantined` counts the quarantines from before the start.
- A crash can come after the patch of a Node and before the write of its `Incident`. Then the next leader does not
  count the node. The next pass of the node is a new quarantine, and the breakers count it then.
- A quarantine counts in the breaker of the rule of its start until its release. A later rule does not move it.
- Near a bound, the passes of the quarantine stage decide the order of the admitted nodes. The reports do not.
