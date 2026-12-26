# Runbook: Circuit Breaker

## Overview

The alert `AcceleratorHealthCircuitBreakerTripped` fires when a circuit breaker of a `PipelinePolicy` trips. The
breaker trips when the quarantine stage would quarantine too many nodes. Then all the work of the policy pauses:

- Each new quarantine of the policy waits.
- A quarantine that holds stays as it is. The stage does not release it, also when its failure ended.
- The drain, the log collection and the remediation of the policy wait.

The breaker does not reset by itself. Reset it only after you find and correct the cause. See
[Circuit Breakers](../circuit-breaker.md) for the concepts.

## Procedure

### 1. Confirm the State

The labels of the alert name the policy, and the rule of the breaker in the label `breaker`. Read the ConfigMap of the
policy:

```bash
kubectl -n kube-accelerator-health-operator get configmap <policy> -o yaml
```

The key `<rule>.state` is `TRIPPED`. The log of the controller-manager has the line `Circuit breaker TRIPPED`.
The line names the node of the trip and the number of the nodes.

### 2. Find the Quarantined Nodes

```bash
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
kubectl get incidents
```

The column of the state label needs the flag `--incident-node-state-label` of the incident controller.

The `Incident`s whose condition `Quarantined` has the message `Waiting for a circuit breaker` wait for the reset.

`maxQuarantined` counts the `Incident`s whose quarantine holds, not the cordoned nodes. Thus a node can be cordoned
and not count:

- A deleted `Incident` frees its slot, but its node stays cordoned. Then the breaker can quarantine one more node.
- A node that an operator cordons does not count.

To keep the slot of a node, do not delete its `Incident`. Set `spec.responsePaused: true`, and keep the `Incident`
until you release the node yourself.

### 3. Find the Cause

Read the `Incident` and the conditions of each quarantined node:

```bash
kubectl get incident <node> -o yaml
kubectl describe node <node>
```

Ask these questions:

- Do all the nodes report the same reason and the same agent? A bug in the agent can be the cause.
- Do the nodes share a rack, a zone or a node pool? A shared part can be the cause.
- Did the failures end by themselves? A short problem of the infrastructure can be the cause.

With kube-state-metrics, this query finds the conditions that change often:

```promql
changes(kube_node_status_condition{condition=~"Device.*|Node.*", status="true"}[1h]) > 2
```

### 4. Correct the Cause

- For a failure of the hardware, repair the hardware.
- For a bad agent or a bad rule, correct the agent or the `PipelinePolicy`. Then restart the apiserver and the
  controller-manager, so that they read the policy again.
- On a small cluster, a percentage bound can trip at the second node. Use a number of nodes there.

### 5. Reset the Breaker

Set the state of the breaker to `CLOSED`, and restart the controller-manager:

```bash
kubectl -n kube-accelerator-health-operator patch configmap <policy> \
  --type=merge -p '{"data":{"<rule>.state":"CLOSED"}}'
kubectl -n kube-accelerator-health-operator rollout restart deployment/controller-manager
```

### 6. Check the Result

After the restart, the paused work of the policy goes on. The quarantine stage releases each node whose failures
ended. Each window starts empty, so the nodes that wait get their quarantine up to `maxQuarantinedInWindow`.

```bash
kubectl -n kube-accelerator-health-operator get configmap <policy> -o yaml
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
```

If the breaker trips again at once, the cause is still there. Go back to step 3.

> [!WARNING]
> The reset does not uncordon a node. It only lets the stages work on the policy again.
