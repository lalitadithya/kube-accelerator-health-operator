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

A pause stops the actions of the stages. It does not stop the work of the requests that the stages created before the
pause. Thus pause first, and then find the open requests.

1. Set `spec.responsePaused` of the `Incident` of the node, and check its value. Do not change the other fields of an
   `Incident`:

   ```bash
   kubectl patch incident <node> --type=merge -p '{"spec":{"responsePaused":true}}'
   kubectl get incident <node> -o jsonpath='{.spec.responsePaused}'
   ```

2. List the open requests of the node, with the state of each:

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

   The `DrainRequest`s are in the namespace of the release, so the command reads each namespace with `-A`. The command
   leaves out the requests that ended:

   - a `RemediationRequest` with `Accepted` `False`, or with `Succeeded`;
   - a `ValidationRequest` in the phase `Succeeded` or `Failed`;
   - a `DrainRequest` with `DrainComplete` `True`.

3. Wait for a minute, and list the open requests again. A pass that read the `Incident` before the patch can still
   create a request.
4. Before the work, ask the owners of the plugins and the tests: no disruptive action may run or wait.

While the pause holds, the stages do not act:

- The quarantine, drain, log collection and remediation stages do not act on the `Incident`. The node stays as it is.
- A drain or a repair stops at its current step, and the stages create no new request.
- The incident controller does not resolve impacts with tests, and the TTL rule of no activity does not apply.

The work of the open requests continues:

- A plugin can still accept and run a `RemediationRequest`, such as a reboot. Ask the owner of the plugin to stop it.
- The validation controller still runs the tests of a `ValidationRequest` on the node. To stop the tests, delete the
  `ValidationRequest`. After the resume, the remediation stage creates it again.
- A drain plugin can still move the pods of a `DrainRequest`.

With its flags on, the incident controller still writes the Node conditions and the state label. The apiserver still
merges the reports of the agents into the `Incident`.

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

The delete of an `Incident` does not change the quarantine of its node. Thus record the quarantine plan first:

```bash
kubectl get incident <node> -o jsonpath='{.status.quarantine.plan}'
```

Then delete the `Incident`:

```bash
kubectl delete incident <node>
```

The garbage collector deletes the requests and the log collector pod of the `Incident`. With its flags on, the incident
controller removes its Node conditions and its state label first.

Then remove only the marks of the recorded plan from the node:

- Each taint of `taints`: `kubectl taint node <node> <key>:<effect>-`.
- Each label of `labels`: `kubectl label node <node> <key>-`.
- The cordon, only when the plan has `cordon`: `kubectl uncordon <node>`.

A plan with no `cordon` did not cordon the node. Keep the cordon of such a node: another system set it, such as a
maintenance. When `Quarantined` has the reason `Unquarantined`, the quarantine stage removed the marks already.

The next report of an open failure creates a new `Incident`, and the response starts again. To keep a node out of the
response, opt it out, or resolve the failure in the agent.

## Opt Out of the Response

### When to Use This

- You do planned maintenance on the nodes, such as a driver upgrade.
- The nodes are test nodes, and you do not want the pipeline to act on them.
- You want to use the pipeline only to record the failures of some nodes.

### How to Opt Out

The opt-out keeps the pipeline from new responses on the nodes. It does not stop a response that runs: the drain and
the repair of an open `Incident` continue. For a node with an open `Incident`, pause the `Incident` first, and check
its open requests. See [How to Pause](#how-to-pause).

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

The apiserver and the controllers read the policies only at their start. Restart them after the change, and wait for
the end of both rollouts. Until then, the old pods decide with the old policies:

```bash
kubectl apply -f opt-out.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
kubectl -n kube-accelerator-health-operator rollout status deployment/apiserver
kubectl -n kube-accelerator-health-operator rollout status deployment/controller-manager
```

Then label the nodes:

```bash
kubectl label node <node> example.com/health-response=off
```

Before the maintenance, check that the nodes have no open `Incident` and no open request. See
[How to Pause](#how-to-pause) for the query of the open requests.

The apiserver still writes the failures of these nodes into their `Incident`s. With `--incident-node-conditions`, the
incident controller still writes their Node conditions. The opt-out does not lift a quarantine that the node already
has.

### How to Opt In Again

```bash
kubectl label node <node> example.com/health-response-
```

A change of the node starts a pass of the quarantine stage. Then the stages act on the open failures of the node again.

## Who Can Stop the Response

The rights to patch and delete `incidents` give these actions. Give them only to the operators.

Only the database mode, or the webhook of the custom resources, lets a user change only `spec.responsePaused`. Turn the
webhook on with `apiserver.incidentWebhook.enabled`. With the webhook off, the default, RBAC alone guards the custom
resources. Then a user who can patch an `Incident` can change all of its spec, also its impacts. Give the right to
patch `incidents` only to the users who may change the whole spec.
