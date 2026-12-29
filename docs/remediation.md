# Remediation

## Overview

The remediation stage repairs the failed entities of a drained node, and then tests them. It asks a remediation plugin
for each recovery action in a `RemediationRequest`. After the failure ends, it tests each entity in a
`ValidationRequest`. When all the entities pass, the quarantine stage releases the node.

### Why Do You Need This?

- **No operator for a common repair**: a reboot or a reset of a device repairs many failures.
- **The right repair first**: the agent that found the failure suggests the repair, from the smallest step to the
  largest.
- **A tested return to service**: a node returns to service only after the failure ends and its tests pass.

## How It Works

The remediation controller acts on an `Incident` with `LogCollected` `True` at its generation, or with `Remediated`
`InProgress`. It skips a deleted or a paused `Incident`. For a new generation, it makes a plan:

1. It selects the open entry of the highest type, as the other stages do.
2. It finds the top rule of the `PipelinePolicy`s with a remediation section that matches this entry and the `Node`.
3. With `enabled: true`, the plan has a target for each entity of the entry. A node entry has one target: the node.
4. Each target gets the merged recovery ladder of its impacts, and the tests of its impacts.
5. The plan also gets the parameters of the remediation section of the rule. It gets the tests of the revalidation
   section of the same rule.
6. With no rule, or with `enabled: false`, the stage does not write. The node stays quarantined until its failure
   ends. Then the quarantine stage releases it with no test. This release holds only for the impacts that their agents
   resolve. The apiserver refuses a `RESOLVED` of an open impact with validation tests: only a passed test resolves it.
   For such impacts, turn on the remediation and its validation in the rule. Else check the recovery, and release the
   node by hand: record the plan, delete the `Incident`, and remove the marks. See
   [How to Delete](cancelling-breakfix.md#how-to-delete).

### The Recovery Ladder

Each recovery step of the merged ladder of a target gives three steps of the stage:

| Step | What it does | It succeeds when |
| --- | --- | --- |
| `Remediate` | Creates the `RemediationRequest` of the action, and waits for its end, with no timeout. | The plugin sets `Succeeded` to `True`. |
| `CoolOff` | Waits for the impacts of the entity to resolve, for not more than the cool-down. | The impacts resolve in the cool-down. |
| `Validate` | Creates a `ValidationRequest` with the tests of the plan and of the impacts. | The tests pass, and the impacts stay resolved. |

The stage runs the steps of a ladder in order:

- A success goes on to the next step.
- A failure skips to the next `Remediate`: the next recovery step of the ladder.
- A passed `Validate` ends the ladder.
- When the last recovery step fails, the ladder fails.

The stage runs the ladder of one target at a time, in the order of the plan. A failed ladder does not stop the next
ladder. When all the ladders end, `Remediated` becomes `True` if each ladder succeeded. Else it becomes `False` with the
reason `Failed`.

The stage writes `Remediated` and its section when it stores a new plan, and at the end of the ladders. The steps
between them do not write: `Remediated` stays `InProgress` with the message of the start. A new escalation request, a
wait for a circuit breaker, and the first step after that wait also write.

When the plan or a step fails, the stage writes the error into the message of `Remediated`, and tries again. For
example, a rule can fail to evaluate on a `Node`. The stored plan stays. A `Remediated` of the generation keeps its
status and reason. Else it is `False` with the reason `InProgress`.

### The Cool-down

After the plugin reports the success of an action, the stage waits. The agent must resolve the impacts of the entity.
The wait lasts not more than the cool-down: 10 minutes by default. `Remediated` stays `InProgress` in this time.

The stage records the result in the condition `CoolOff` of the `RemediationRequest`. `CoolOffSuccess` tells that the
impacts resolved in the cool-down. `CoolOffFailure` tells that an impact stayed open, and the next recovery step runs.
An impact with validation tests does not count, because a passed test resolves it.

### Validation

After the cool-down, the stage tests the entity with a `ValidationRequest`. The request has the trigger
`Revalidation`. Its target is the node of the `Incident`, with the device for a device target. Its tests are:

- The tests of the top rule with a revalidation section that matches. This rule can be another rule than the rule
  that decided the remediation.
- The validation tests of the impacts of the entity, which the agents sent.

With no test, the step passes at once. With more than 16 tests, the step fails. The validation controller runs the
tests: see [Validation](validation.md). A request that skipped a test, because the test needs more nodes in a run, did
not test the entity: the step fails.

When `Remediated` becomes `True`, the incident controller resolves each open impact with validation tests. Then the
quarantine stage releases the node.

### Escalation

A recovery step on the node in the ladder of a device moves the failure to the node:

1. The stage records an `Escalation` request for each open impact of the device in `status.remediation.requests`. The
   request has the reopen count of the impact. The request of a repeated failure replaces the request of the earlier
   failure.
2. The incident controller copies each impact into the node entry of the same severity: `DeviceFailed` to
   `NodeFailed`, and `DeviceDegraded` to `NodeDegraded`.
3. The copy has the node steps of the ladder, and the agent of the incident controller.
4. The node entry now has the highest type. The stages drain the whole node, and remediate the node.
5. The copy resolves when its source impacts resolve. Then the escalation step of the device succeeds.
6. A request of an earlier failure does not open the copy again. Thus a repeated failure first gets the steps of its
   device, and the node steps only after a new escalation.

A recovery step on a node group fails the ladder: the core does not support node groups.

### Failure Cases

These rules decide the result when a step fails:

- When a step of the ladder fails, the stage does the next recovery step.
- After a failed test, only a later passed test releases the node.
- After a failed test of a device, a node step runs only when the impact has tests from the agent.
- The failure of a device can end before its repair fails. Then a node step of its ladder has no open impact to
  escalate, and does no work. Such a step does not end the failure of the repair: the ladder fails, and the quarantine
  stage holds the node. A later recovery step that succeeds can end the failure.
- A node step that escalated an open impact succeeds when the impact resolves. Then the ladder ends with success.
- A `RemediationRequest` that the plugin refuses, with `Accepted` `False`, fails its step.

When the remediation fails, `Remediated` is `False` with the reason `Failed`. The quarantine stage holds the node: the
condition `Quarantined` has the message `Holding the node: the remediation failed`.

## Configuration

See [Remediation Configuration](configuration/remediation.md) for each field and flag.

```yaml
rules:
- name: gpu-failures
  match:
    all:
    - kind: Incident
      expression: incident.type in ['NodeFailed', 'DeviceFailed']
  remediation:
    enabled: true
    parameters:
      force: "false"
  revalidation:
    enabled: true
    tests:
    - name: dcgm-diag-test
```

## Key Features

### Plugins Do the Work

The core creates one `RemediationRequest` for each action. It needs no template: a remediation plugin watches the
requests, and does the action of its kind. See [Write a Remediation Plugin](remediation-plugin.md).

### Merged Ladders

Two agents can report the same entity with two ladders. The stage merges them into one ladder for the entity:

- Each recovery step comes once.
- One ladder keeps the order of its agent.
- Two or more ladders put the steps on a device first, then the steps on the node. Thus each device step runs before
  an escalation to the node.
- In one scope, the steps follow the order of `controllerManager.remediation.actionPriority`. The actions that are not
  in this list come after it, by name.
- A merged ladder has at most 16 steps. A longer ladder fails the entity before any request.
- A step that cannot run fails the ladder after the steps before it. An action that gives no valid request name is
  such a step.

The default order is `COMPONENT_RESET`, `REBOOT`, `RESTART_BM`, `REPLACE_VM`, `CONTACT_SUPPORT`: the smallest repair
first.

### Requests that Stay

The stage never deletes a request. The `Incident` controls each request, so the garbage collector deletes the requests
with the `Incident`. A request name holds a hash of the node and the entity, the action, and the occurrence of the
entity. Thus a new pass finds the request of an earlier pass.

The occurrence is the number of times the impacts of the entity opened: one for each impact, and one for each reopen.
It counts the impacts of the entity in both entries of its scope: `DeviceFailed` and `DeviceDegraded` for a device,
and `NodeFailed` and `NodeDegraded` for the node. A resolve does not change it. Thus a repeated failure, or a new impact
of the entity, gets new requests. Its ladder starts again at the first step, and the tests of the earlier occurrence
do not count.

### Plan Changes

When an entry of a higher type opens, the stage cancels the old steps. A started `Remediate` or `Validate` cannot stop.
The new plan waits for each request of the old plan that runs and that its steps lack. This applies also to an
entity of the new plan. A new plan of the same type waits in the same way. A request of the same name goes on in
the new steps. When the new plan has a lower type, or no plan, the stage first finishes the old steps.

An impact that opens while a repair of its entity runs is a new occurrence. Thus the entity gets a second repair after
the first repair ends.

An entry of a higher type waits for the drain and the log collection. In this time, the stage only follows the
requests of the old plan that run. It starts no new step of the old plan. Thus a failed repair of a device does not
start the next repair while the node drains.

### Circuit Breakers

The stage checks the [circuit breakers](circuit-breaker.md) of the policy of its rule before each step. While a breaker
of the policy is `TRIPPED`, the stage creates no request and moves no step. A remediation that runs, or a remediation
of a changed `Incident`, waits: `Remediated` becomes `False` with the reason `InProgress` and the message
`Waiting for a circuit breaker`. A remediation that ended keeps its condition. A request that a plugin already runs
goes on. The stage continues after the reset of the breaker and a restart. The `Incident` keeps the policy in
`status.remediation.policy`.

## Related Documentation

- [Write a Remediation Plugin](remediation-plugin.md) shows how to do the actions.
- [Validation](validation.md) shows how the tests run.
- [Stop the Response](cancelling-breakfix.md) shows how to stop a remediation.
