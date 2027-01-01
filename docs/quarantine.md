# Quarantine

## Overview

The quarantine stage is the first protection of the pipeline against a failed node. When an `Incident` has an unresolved
entry, the stage keeps new workloads off its node. It cordons the node, taints it, labels it, or does all three, as the
`PipelinePolicy` says.

### Why Do You Need This?

When the scheduler does not know that a node failed, it continues to send work to the node:

- **Silent data corruption**: a bad accelerator can give wrong results, and waste days of compute time.
- **Failed jobs**: one bad device can stop a distributed job on many nodes.
- **Idle hardware**: the healthy devices of a job wait for the failed one.

The quarantine stage stops new work on the node. The drain stage then moves the work that runs on it.

## How It Works

The quarantine controller reads each `Incident`. It skips a deleted `Incident`, and an `Incident` with
`spec.responsePaused: true`. For a new generation of the `Incident`, or with no stored plan, it makes a plan:

1. It selects the unresolved entry of the highest type: `NodeFailed`, then `NodeDegraded`, `DeviceFailed`,
   `DeviceDegraded`.
2. It finds the top rule of the `PipelinePolicy`s with a quarantine policy that matches this entry and the `Node`.
3. With `enabled: true`, the plan is `Quarantine` with the cordon, the taint and the label of the policy.
4. With no unresolved entry, the plan is `Unquarantine` with the parts of the stored plan: the unquarantine of the node.
   The unquarantine evaluates no rule. An `Incident` with no `Quarantined` has nothing to unquarantine, so the stage
   does not write.
5. With no rule, or with `enabled: false`, the stage does not write, and the later stages do not start.

Then the controller applies the plan to the `Node` with one merge patch:

- It adds the parts of the plan that the `Node` does not have.
- It lifts the parts of an older plan that the new plan does not have.
- Before a new quarantine, it asks the [circuit breaker](circuit-breaker.md) of the rule. When the breaker refuses,
  the reconcile stops with one log line and does not write.
- It writes the plan to `status.quarantine`, and the condition `Quarantined`.

When the plan or its application fails, the stage writes the error into the message of `Quarantined`, and tries again.
For example, a rule can fail to evaluate on a `Node`. The stored plan stays, and `Quarantined` keeps its status, its
reason and its generation. Thus a quarantine that holds stays `True` with the reason `Succeeded`: the circuit breaker
still counts it, and the drain of a new generation waits until its plan succeeds. With no `Quarantined`, the condition
is `False` with the reason `InProgress`.

**When the stage quarantines a node:**

- With a cordon or a `NoSchedule` taint, the scheduler does not schedule new pods on the node. A `PreferNoSchedule`
  taint or a label alone does not stop the scheduler.
- The pods on the node continue to run. The drain stage moves them.
- The taint of a quarantine has the effect `NoSchedule` or `PreferNoSchedule`. Only the drain stage moves pods.

**When all the entries of the `Incident` resolve:**

- While `Remediated` is `Started` or `InProgress`, the stage waits. `Quarantined` has the message `Waiting for
  remediation`.
- When `Remediated` is `Failed`, the stage holds the node. The message is `Holding the node: the remediation failed`.
- Else, the stage lifts the quarantine. `Quarantined` becomes `False` with the reason `Unquarantined`.

The unquarantine lifts the enabled cordon, each taint and each label of the stored plan. It lifts them also when the
node had them before the quarantine. A cordon with `enabled: false` adds no cordon, and the unquarantine lifts no cordon
for it. If you cordon nodes for maintenance, quarantine with a taint, not with a cordon. Then the unquarantine removes
only the taint of the quarantine.

### Rule-Based Decisions with CEL

A rule of a `PipelinePolicy` matches with CEL expressions:

- `kind: Incident` reads one entry of the `Incident` as the variable `incident`.
- `kind: Node` reads the metadata and the spec of the `Node` as the variable `node`.

Examples:

- Quarantine each failure: `incident.type in ['NodeFailed', 'DeviceFailed']`.
- Read a node label:
  `'example.com/pool' in node.metadata.labels && node.metadata.labels['example.com/pool'] == 'training'`.
- Read an impact: `incident.impact.exists(i, i.reason == 'GpuXidError')`.

The unquarantine reads no rule: it lifts the parts of the stored plan. Thus a rule that does not match a resolved entry
cannot keep a node quarantined.

See [PipelinePolicy Configuration](configuration/pipeline-policy.md) for the variables.

## Configuration

For each field of the quarantine policy and of a circuit breaker, see
[Quarantine Configuration](configuration/quarantine.md).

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
        expression: incident.type in ['NodeFailed', 'DeviceFailed']
    quarantine:
      enabled: true
      cordon:
        enabled: true
      taint:
        key: example.com/accelerator-failed
        value: "true"
        effect: NoSchedule
      label:
        key: example.com/quarantined
        value: "true"
    circuitBreaker:
      enabled: true
      window: 5m
      maxQuarantinedInWindow: 10%
      maxQuarantined: 20%
```

## Key Features

### Level Triggered Repair

The stage applies its plan again on each reconcile. When someone removes a part of a quarantine, the stage adds it
again, also while it holds the node for the remediation. Thus a manual uncordon does not cancel a quarantine. NVSentinel
ends the quarantine at a manual uncordon. The metric `accelerator_health_quarantine_repairs_total` counts these repairs.

To uncordon a quarantined node by hand, first pause its `Incident` with `spec.responsePaused: true`. Then the stage does
not act on it. See [Stop the Response](cancelling-breakfix.md).

### One Rule Decides

The top rule that matches decides the whole quarantine. The stage does not join the parts of two rules. The unquarantine
lifts only the parts of the stored plan.

### Escalation

A new entry of a higher type gives a new plan. The stage lifts the parts that only the old plan has, and adds the new
parts. A plan of a lower type does not lift a quarantine while `Remediated` is `Started`, `InProgress` or `Failed`.
The stage then adds again the parts of the held plan that the node lacks.

### Cached Node Fields

The `node` variable comes from the cache of the controller-manager. The cache keeps only the label and annotation keys
that the rules read, and the keys of the quarantine labels. A rule reads a key that the cache drops as absent. The
cache never keeps the managed fields, so a rule cannot read them.

A rule that reads a label with a fixed key keeps one key. A rule that reads a label with a computed key keeps all the
labels of each node:

```text
'example.com/pool' in node.metadata.labels                        # keeps one key
node.metadata.labels.exists(k, k.startsWith('example.com/'))      # keeps all the labels
```

### Circuit Breakers

Before each new quarantine, the stage asks the [circuit breaker](circuit-breaker.md) of its rule. This includes a node
that already has the parts of the plan, such as the cordon of an operator. The `Incident` keeps the rule of the
quarantine in `status.quarantine.rule` until the unquarantine.

While the breaker of a rule is `TRIPPED`, the stage pauses all the work of that rule. The other rules go on, also the
other rules of its policy. The reconcile stops with one log line, and the stage writes no status:

- A new quarantine waits. The `Incident` gets no `Quarantined` condition.
- A quarantine that holds stays as it is. The stage does not repair, grow or unquarantine it. Thus `Quarantined` stays
  `True`.

The work goes on after the reset of the breaker and a restart.

### No Finalizer

The stage has no finalizer on an `Incident`. The delete of an `Incident` leaves its node as it is. After the delete,
uncordon the node yourself, and remove the taint and the label of the quarantine.

### Optimistic Locking

Each patch of a `Node` has the `resourceVersion` of the cached `Node`. A patch from a stale `Node` gets a conflict, and
the controller runs the reconcile again. Thus a stale cache cannot write its gaps over the live `Node`. An unquarantine
that finds nothing to lift in the cached `Node` sends no patch. When the cache gets a part of the quarantine later, the
`Node` event starts a reconcile, and the reconcile lifts the part.

## Related Documentation

- [Circuit Breakers](circuit-breaker.md) stop the quarantines when too many nodes fail.
- [Integrations](INTEGRATIONS.md) shows how your systems find a quarantined node.
- [Incident Controller](incident-controller.md) shows the unresolved failures and the state of each node in its gauges.
