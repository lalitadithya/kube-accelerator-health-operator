# Runbook: Node Conditions

## Overview

With the flag `--incident-node-conditions`, the chart value `controllerManager.incident.nodeConditions`, the incident
controller writes one Node condition for each entry type of the `Incident` of a node. Examples are `DeviceFailed` and
`NodeFailed`. The status is `True` while the entry has an open impact.

The alert `AcceleratorHealthOpenFailureOld` fires when a failure of a node stays open for more than one day. Its value
starts at the last transition of the oldest open condition of the node. Thus the chart adds the alert only with the
Node conditions on. With them off, read the impacts of the `Incident` in step 1.

Use this page for two cases:

- A failure stays open too long.
- A node has an open failure, but the pipeline does not act on it.

## Procedure

### 1. Read the Conditions and the Incident

```bash
kubectl describe node <node>
kubectl get incident <node> -o yaml
```

The message of each condition lists the open impacts: the entity, the reason and the first step of the recovery
ladder. Each impact in the `Incident` names its agent.

### 2. A Failure Stays Open

Only the agent of an impact resolves it, or a passed validation test of the impact. Check these points:

- Does the health check of the agent still run on the node? A check that stops sends no `RESOLVED`.
- Does the impact ask for validation tests? Then only a passed test resolves it. Find the `ValidationRequest` of the
  node.
- Did the repair end? See [Quarantined Nodes](quarantined-nodes.md).

If the failure ended and the agent cannot report it, the impact stays open. A delete of the `Incident` drops each of
its entries and requests, also those of the other failures of the node. Thus check them first:

1. Read each entry of the `Incident`, and each impact with `resolved: false`. You must know that each of these faults
   is clear.
2. List the open requests of the node, with the state of each. The command leaves out the requests that ended:

   ```bash
   kubectl get remediationrequests,validationrequests,drainrequests -A -o json | jq -r '
     def condition($type): ([.status.conditions[]? | select(.type == $type) | .status][0] // "none");
     .items[]
     | select(any(.metadata.ownerReferences[]?; .kind == "Incident" and .name == "<node>"))
     | (if .kind == "RemediationRequest" then "Accepted=\(condition("Accepted")) Succeeded=\(condition("Succeeded"))"
        elif .kind == "ValidationRequest" then "phase=\(.status.phase // "none")"
        else "DrainComplete=\(condition("DrainComplete"))" end) as $state
     | select($state | test("Accepted=False|Succeeded=(True|False)|phase=(Succeeded|Failed)|DrainComplete=True") | not)
     | "\(.kind)/\(.metadata.name) \(.metadata.namespace // "-") \($state)"'
   ```

3. Delete the `Incident`, and release the node, only when each fault is clear and no request runs. See
   [How to Delete](../cancelling-breakfix.md#how-to-delete).

### 3. The Pipeline Does Not Act on a Failure

Check these causes, in this order:

1. An operator paused the response: `spec.responsePaused` of the `Incident` is `true`.
2. The agent sends the failure as `INFO`. The incident service skips an `INFO` incident: only the history keeps it,
   when `apiserver.history.enabled` is on.
3. No rule of a `PipelinePolicy` matches the entry, or the top rule turns the quarantine off.
4. A circuit breaker of the policy is `TRIPPED`. See [Circuit Breaker](circuit-breaker.md).
5. The controller-manager does not run. See [Controller-manager](controller-manager.md).

The condition `Quarantined` of the `Incident` tells which case applies. With no rule, the stage writes no condition.

### 4. Check the Rules

The apiserver and the controller-manager read the policies only at their start. After a change of a policy, restart
both:

```bash
kubectl get pipelinepolicies -o yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
```
