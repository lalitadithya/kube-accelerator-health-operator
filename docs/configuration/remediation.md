# Remediation Configuration

## Overview

The remediation stage asks a plugin for each recovery action, and then tests the repaired entities. This document
describes the remediation and revalidation sections of a rule, and the flags of the remediation controller. See
[Remediation](../remediation.md) for how the stage works.

## The Remediation Section

```yaml
remediation:
  enabled: true
  parameters:
    force: "false"
```

| Field | Description |
| --- | --- |
| `enabled` | `true`: repair the entities. `false`: stop the pipeline at the remediation. |
| `parameters` | Up to 32 keys and values. Each `RemediationRequest` of the rule gets them, for the plugin. |

A disabled section takes no `parameters`.

## The Revalidation Section

```yaml
revalidation:
  enabled: true
  tests:
  - name: dcgm-diag-test
```

| Field | Description |
| --- | --- |
| `enabled` | `true`: test each repaired entity with the tests of the section. `false`: test each entity only with the tests of its impacts. With no test, the entity passes. |
| `tests` | The names of 1 to 16 `ValidationTest`s. A disabled section names no test. A test with a Pod template stops the start: only a `Preflight` rule runs it. |

As for each stage, the first rule with a revalidation section that matches gives the tests. This rule can be another
rule than the rule of the remediation section. A rule with `enabled: false` gives
no test. Each test must be a `ValidationTest` of a file. A test of no file stops the start of the controller-manager
and of the apiserver. So does a test that needs more than one node in a run with the `batchFailurePolicy` `Ignore`: the
validation of one entity always skips such a test.

The tests of the impacts, which the agents sent, run with these tests. A target with more than 16 tests in all fails
its validation.

## The Cool-down

```yaml
controllerManager:
  remediation:
    coolDown: 10m
```

The cool-down is the longest wait for the impacts of an entity to resolve after the success of its
`RemediationRequest`. When an impact stays open after the cool-down, the next recovery step runs. When no step is left,
the remediation fails.

Choose a cool-down that is longer than the time that your agents need to see the end of a failure.

## The Action Priority

```yaml
controllerManager:
  remediation:
    actionPriority: [COMPONENT_RESET, REBOOT, RESTART_BM, REPLACE_VM, CONTACT_SUPPORT]
```

The action priority orders the recovery steps of a merged ladder: the ladder of an entity whose impacts have two or
more ladders. These rules apply:

- The actions of the list come first, in the order of the list.
- The actions that are not in the list come after it, by name.
- A single ladder keeps the order of its agent.
- The list names each action once, with no empty action. Else the controller-manager does not start.

Put the smallest repair first, so that a reset of a device comes before a reboot of the node.

## Flags

| Flag | Chart value | Default | Description |
| --- | --- | --- | --- |
| `--remediation-cool-down` | `controllerManager.remediation.coolDown` | `10m0s` | The longest wait for the impacts of an entity to resolve after the success of its `RemediationRequest`. |
| `--remediation-action-priority` | `controllerManager.remediation.actionPriority` | None | The order of the recovery actions of a merged ladder. The chart sets the list above. With no list, the actions come by name. |
| `--remediation-qps` | `controllerManager.remediation.qps` | `500` | The QPS of the client of the controller. |
| `--remediation-burst` | `controllerManager.remediation.burst` | `1000` | The burst of the client of the controller. |
| `--remediation-concurrent-reconciles` | `controllerManager.remediation.concurrentReconciles` | `16` | The passes that run at the same time. The chart sets `64`. |
| `--remediation-normal-event-qps` | `controllerManager.remediation.normalEventQPS` | `5` | The most `Normal` Events that the controller writes each second. `0` writes none. See [Read the Events of a Stage](../INTEGRATIONS.md#read-the-events-of-a-stage). |

## Metrics

| Metric | Description |
| --- | --- |
| `accelerator_health_remediation_requests_total` | The `RemediationRequest`s that ended, by action and result. |
| `accelerator_health_stage_transitions_total{stage="remediation"}` | The changes of the condition `Remediated`. |

See [Metrics](../METRICS.md#remediation).
