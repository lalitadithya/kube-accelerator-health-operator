# Runbook: Circuit Breaker

## Overview

Use this page when the circuit breaker of a rule of a `PipelinePolicy` trips: the gauge
`accelerator_health_quarantine_breaker_state` with the state `TRIPPED` is 1. The breaker trips when the quarantine
stage would quarantine too many nodes. Then all the work of the rule
pauses. The other rules go on, also the other rules of its policy:

- Each new quarantine of the rule waits.
- A quarantine of the rule that holds stays as it is. The stage does not unquarantine it, also when its impact resolved.
- The drain, the log collection and the remediation of the rule wait.

The breaker does not reset by itself. Reset it only after you find and correct the cause. See
[Circuit Breakers](../circuit-breaker.md) for the concepts.

## Procedure

### 1. Confirm the State

The label `breaker` of the gauge names the rule of the breaker, and the label `policy` names its policy. Read the
ConfigMap of the breaker:

```bash
kubectl -n kube-accelerator-health-operator get configmap circuit-breaker-<rule> -o yaml
```

The key `state` is `TRIPPED`. The log of the controller-manager has the line `Circuit breaker TRIPPED`. The line
names the node of the trip and the number of the nodes.

### 2. Find the Nodes of the Rule

```bash
kubectl get incidents
```

The column `Quarantined` shows the reason of the condition of the quarantine stage.

The status of an `Incident` keeps the rule of each stage: `status.quarantine.rule`, `status.drain.rule`,
`status.logCollection.rule` and `status.remediation.rule`. This command lists the `Incident`s whose work waits for the
reset of the rule:

```bash
kubectl get incidents -o json | jq -r --arg rule <rule> '.items[]
  | select(any(.status.quarantine.rule, .status.drain.rule, .status.logCollection.rule, .status.remediation.rule;
      . == $rule))
  | .metadata.name'
```

A refused quarantine writes no status. Thus the `Incident`s of a new quarantine that waits have an unresolved entry and
no condition `Quarantined`. This command lists them:

```bash
kubectl get incidents -o json | jq -r '.items[]
  | select(.spec.responsePaused != true)
  | select(any(.spec.incidents[]?.impact[]?; .resolved | not))
  | select(all(.status.conditions[]?; .type != "Quarantined"))
  | .metadata.name'
```

The list also has the `Incident`s of other rules that wait, and the `Incident`s that no rule quarantines. Compare the
entries of each `Incident` with the match of the rule.

`maxQuarantined` counts the `Incident`s whose quarantine holds, not the cordoned nodes. Thus a node can be cordoned
and not count:

- A deleted `Incident` frees its slot, but its node stays cordoned. Then the breaker can quarantine one more node.
- A node that an operator cordons does not count.

To keep the slot of a node, do not delete its `Incident`. Set `spec.responsePaused: true`, and keep the `Incident`
until you unquarantine the node yourself.

### 3. Find the Cause

Read the `Incident` of each quarantined node:

```bash
kubectl get incident <node> -o yaml
```

Ask these questions:

- Do all the nodes report the same reason and the same agent? A bug in the agent can be the cause.
- Do the nodes share a rack, a zone or a node pool? A shared part can be the cause.
- Did the impacts resolve by themselves? A short problem of the infrastructure can be the cause.

This query counts the nodes with an unresolved failure, by entry type and reason:

```promql
sum by (type, reason) (accelerator_health_incident_entry_unresolved)
```

### 4. Correct the Cause

- For a failure of the hardware, repair the hardware.
- For a bad agent or a bad rule, correct the agent or the `PipelinePolicy`. Then restart the apiserver and the
  controller-manager, so that they read the policy again.
- On a small cluster, a percentage bound can trip at the second node. Use a number of nodes there.

### 5. Reset the Breaker

Set the state of the breaker of the rule to `CLOSED`, and restart the controller-manager:

```bash
kubectl -n kube-accelerator-health-operator patch configmap circuit-breaker-<rule> \
  --type=merge -p '{"data":{"state":"CLOSED"}}'
kubectl -n kube-accelerator-health-operator rollout restart deployment/controller-manager
```

### 6. Check the Result

After the restart, the paused work of the rule goes on. The quarantine stage unquarantines each node whose impacts
resolved. Each window starts empty, so the nodes that wait get their quarantine up to `maxQuarantinedInWindow`.

```bash
kubectl -n kube-accelerator-health-operator get configmap circuit-breaker-<rule> -o yaml
kubectl get incidents
```

If the breaker trips again at once, the cause is still there. Go back to step 3.

> [!WARNING]
> The reset does not uncordon a node. It only lets the stages work on the rule again.
