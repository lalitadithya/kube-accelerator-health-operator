# Stop the Response

## Overview

The pipeline gives three ways to stop its response to a failure:

1. **Pause**: stop the stages on one `Incident` for a time, and keep the node as it is.
2. **Delete the Incident**: end the current response, and handle the node by hand.
3. **Opt out**: keep the pipeline off a set of nodes with a rule of the `PipelinePolicy`.

A manual uncordon does not stop the response. The pipeline is level triggered: the quarantine stage applies its plan
again on its next pass.

## Pause an Incident

### When to Use This

- You must look at the node before its drain or its repair.
- You want to apply another fix by hand.
- A false report started the response, and you wait for the agent to resolve it.

### How to Pause

Set `spec.responsePaused` of the `Incident` of the node. Do not change the other fields of an `Incident`:

```bash
kubectl patch incident <node> --type=merge -p '{"spec":{"responsePaused":true}}'
```

While the pause holds:

- The quarantine, drain, log collection and remediation stages do not act on it. The node stays as it is.
- A drain or a repair that runs stops at its current step. A `RemediationRequest` that a plugin runs continues.
- The incident controller still writes the Node conditions and the state label.
- The incident controller does not resolve impacts with tests, and the TTL rule of no activity does not apply.
- The apiserver still merges the reports of the agents into the `Incident`.

### How to Resume

```bash
kubectl patch incident <node> --type=merge -p '{"spec":{"responsePaused":false}}'
```

The stages continue from the current state of the `Incident`.

## Delete an Incident

### When to Use This

- A flow did not end, for example after the cool-down ended with the failure still open.
- You repaired the node by hand, and want to return it to service.

### How to Delete

The delete of an `Incident` does not change its node, so uncordon the node after the delete:

```bash
kubectl delete incident <node>
kubectl uncordon <node>
```

The garbage collector deletes the requests and the log collector pod of the `Incident`. The incident controller removes
its Node conditions and its state label first. Remove the taints and the labels of the quarantine by hand.

The next report of an open failure creates a new `Incident`, and the response starts again. To keep a node out of the
response, opt it out, or resolve the failure in the agent.

## Opt Out of the Response

### When to Use This

- You do planned maintenance on the nodes, such as a driver upgrade.
- The nodes are test nodes, and you do not want the pipeline to act on them.
- You want to use the pipeline only to record the failures of some nodes.

### How to Opt Out

Add a rule with a high priority that matches the nodes, and turns the quarantine off. The top rule with a quarantine
section decides, so the stages do not start:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: PipelinePolicy
metadata:
  name: opt-out
spec:
  rules:
  - name: opted-out-nodes
    priority: 1000
    match:
      all:
      - kind: Node
        expression: "'example.com/health-response' in node.metadata.labels && node.metadata.labels['example.com/health-response'] == 'off'"
    quarantine:
      enabled: false
```

The apiserver and the controllers read the policies only at their start. Restart them after the change:

```bash
kubectl apply -f opt-out.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
```

Then label the nodes:

```bash
kubectl label node <node> example.com/health-response=off
```

The apiserver still writes the failures of these nodes into their `Incident`s. The incident controller still writes
their Node conditions. The opt-out does not lift a quarantine that the node already has.

### How to Opt In Again

```bash
kubectl label node <node> example.com/health-response-
```

A change of the node starts a pass of the quarantine stage. Then the stages act on the open failures of the node again.

## Who Can Stop the Response

In the CRD mode, the rights to patch and delete `incidents` give these actions. Give them only to the operators. In the
CRD mode, no webhook checks the user writes. Thus a user who can patch an `Incident` can also change its impacts. In a
database mode, the apiserver lets a user change only `spec.responsePaused`.
