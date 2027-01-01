# PipelinePolicy Configuration

## Overview

A `PipelinePolicy` tells each stage of the pipeline what to do with the failures of a node. It is a cluster-scoped
custom resource with a list of rules. A rule matches an entry of an `Incident` and the `Node`, and has a policy for one
or more stages. A rule can also have a circuit breaker of its quarantines.

With no `PipelinePolicy`, the stages act on no node, and the apiserver keeps no impact in an `Incident`.

## A Rule

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: PipelinePolicy
metadata:
  name: gpu-nodes
spec:
  rules:
  - name: training
    priority: 100
    match:
      all:
      - kind: Incident
        expression: incident.type in ['NodeFailed', 'DeviceFailed']
      - kind: Node
        expression: "'example.com/pool' in node.metadata.labels && node.metadata.labels['example.com/pool'] == 'training'"
    quarantine:
      enabled: true
      cordon:
        enabled: true
    circuitBreaker:
      enabled: true
      maxQuarantinedInWindow: 10%
    drain:
      enabled: true
      podPolicies:
      - namespaces: ["training-*"]
        mode: Evict
    logCollection:
      enabled: true
    remediation:
      enabled: true
    revalidation:
      enabled: true
      tests:
      - name: dcgm-diag-test
```

| Field | Description |
| --- | --- |
| `name` | The name of the rule in the status, the logs and the metrics: at most 63 lowercase letters, digits and dashes. |
| `priority` | The priority of the rule. Of the rules that match, the rule with the highest priority decides. |
| `match` | The condition of the rule: `all` or `any` of a list of CEL expressions. |
| `quarantine` | The quarantine policy. See [Quarantine Configuration](quarantine.md). |
| `circuitBreaker` | The limit of the quarantines of the rule. See [Quarantine Configuration](quarantine.md#circuit-breakers). |
| `drain` | The drain policy. See [Drain Configuration](drainer.md). |
| `logCollection` | The log collection policy. See [Log Collection](../log-collection.md#configuration). |
| `remediation` | The remediation policy. See [Remediation Configuration](remediation.md). |
| `revalidation` | The revalidation policy: the tests after a repair. See [Remediation Configuration](remediation.md). |

A rule needs the policy of at least one stage. The circuit breaker is not a stage: an enabled breaker needs an enabled
quarantine policy in its rule. A `PipelinePolicy` has at most 64 rules.

The name of a rule is unique in all the `PipelinePolicy`s. The status of an `Incident` keeps the name of the rule of
each stage. The circuit breaker of a rule also has the name of the rule. The apiserver and the controller-manager read
the policies at their start. A rule name in two policies stops the start with an error that names the rule and the two
policies.

## Match

A match has `all` or `any`, with 1 to 16 conditions. `all` matches when each condition matches, and `any` matches when
one condition matches. A condition has a kind and a CEL expression that returns a bool:

| Kind | Variable | What it reads |
| --- | --- | --- |
| `Incident` | `incident` | One entry of the `Incident`: the selected entry of the stage. |
| `Node` | `node` | The metadata and the spec of the `Node` of the `Incident`. |

A `PipelinePolicy` takes no `Pod` condition. An expression has at most 4,096 characters.

### The Incident Variable

The variable `incident` has each field of one entry, also the fields with no value:

| Field | Type | Description |
| --- | --- | --- |
| `incident.type` | string | `DeviceFailed`, `DeviceDegraded`, `NodeFailed` or `NodeDegraded`. |
| `incident.selector` | map or null | The node of a node entry, as `kind` and `match`. Null for a device entry. |
| `incident.impact` | list | The impacts of the entry. |
| `incident.impact[].entity` | map or null | The device of the impact, as `kind` and `match`. Null for an impact of the node. |
| `incident.impact[].reason` | string | The reason of the impact. |
| `incident.impact[].agent` | string | The agent of the impact, as `namespace/name`. |
| `incident.impact[].resolved` | bool | True after the resolve of the impact. |
| `incident.impact[].recoveryLadder` | list or null | The steps of the impact, each with `scope` and `action`. |
| `incident.impact[].validationTests` | list or null | The tests of the impact. |

The variable has the type of this view. Thus the start refuses a rule that reads a field that the view does not have.
It also refuses a compare of a field with a value of another type.

Examples:

```text
incident.type in ['NodeFailed', 'DeviceFailed']
incident.impact.exists(i, i.reason == 'GpuXidError')
incident.impact.exists(i, i.entity != null && i.entity.kind == 'gpu')
incident.impact.all(i, i.agent.startsWith('gpu-health/'))
```

The unquarantine evaluates no rule: it lifts the parts of the stored quarantine plan. Thus a rule that does not match a
resolved entry cannot keep a node quarantined. See [Quarantine](../quarantine.md#rule-based-decisions-with-cel).

### The Node Variable

The variable `node` has the metadata and the spec of the `Node`, from the cache of the controller-manager. Of the
status, it has only the condition `NewNodeValidated`. The cache keeps only the label and annotation keys that the rules
read. A key that the cache drops reads as absent.

Guard each label that a node can lack with a test of the key:

```text
'example.com/pool' in node.metadata.labels && node.metadata.labels['example.com/pool'] == 'training'
```

An expression that reads a map with a computed key keeps the whole map in the cache, for each node. The apiserver has no
`Node`, so each `Node` condition matches for it.

## Rule Order

The pipeline joins the rules of all the policies in one order:

1. The highest priority first.
2. For an equal priority, the name of the policy.
3. In one policy, the place of the rule.

For each stage, the first rule that has the policy of the stage, and that matches, decides. Each stage reads the
selected entry of the `Incident`: the unresolved entry of the highest type. When no entry has an unresolved impact, the
rules read each entry, for the unquarantine of the node.

## Stage Policies and the Chain of Stages

Each stage policy has a field `enabled`:

| Policy | `enabled: true` | `enabled: false` |
| --- | --- | --- |
| `quarantine` | Quarantine the node with the cordon, the taint and the label of the policy. | Keep the node out of quarantine. |
| `drain` | Drain the node with the pod policies in `podPolicies`. | Stop the pipeline at the drain. |
| `logCollection` | Collect the logs of the node. | Do not collect the logs. |
| `remediation` | Repair the node with `RemediationRequest`s. | Stop the pipeline at the remediation. |
| `revalidation` | Test each repaired entity with the tests of the policy. | Test each repaired entity only with the tests of its impacts. |

A stage starts only when the stage before it succeeded. A stage does not write when no rule has its policy, or when
the policy has `enabled: false`. Then the later stages do not start. The log collection is the exception: with
no rule, `LogCollected` becomes `True`, and the remediation goes on.

The unquarantine does not wait for a stage that did not start. When the impacts resolve, the quarantine stage
unquarantines the node with no test.

## The Apiserver and the Rules

The apiserver reads the rules at its start. It keeps a new impact only when a rule of any stage can select its entry.
It drops the new impacts of an entry that no rule selects, and logs the drop. It never drops the resolve of an impact.

## A Rule That Fails

A rule that fails to evaluate does not match, and the evaluation goes on. When the failed rule could have won, the stage
returns an error, and the reconcile runs again. The metric `accelerator_health_rule_set_errors_total` counts the
failures by stage and rule, and `accelerator_health_rule_set_matches_total` counts the decisions that each rule won. An
evaluation stops when its CEL cost goes over 1,000,000.

A rule that does not compile stops the start of the apiserver and of the controller-manager.

## The CRD Checks

The CRD refuses a policy with these errors:

| Message | Fix |
| --- | --- |
| `set at least one of quarantine, drain, logCollection, remediation and revalidation` | Add a stage policy. |
| `match can use only Incident and Node rules` | Remove the `Pod` condition. |
| `set exactly one of all and any` | Use `all` or `any`. |
| `an enabled quarantine sets at least one of an enabled cordon, taint and label, and a disabled quarantine sets none of them` | Add a mark, or set `enabled: false` with no mark. |
| `cordon.enabled: Required value` | Set `enabled` in the `cordon`. |
| `an enabled drain sets podPolicies, and a disabled drain sets no other field` | Add pod policies, or remove them. |
| `a disabled remediation sets no other field` | Remove the parameters of a disabled remediation. |
| `a disabled revalidation names no test` | Remove the tests of a disabled revalidation. |

## The Start Checks

The apiserver and the controller-manager check the rules at their start. Each error stops the start, and names the
rule:

- Two rules with one name, or an expression that does not compile.
- An `Incident` rule that reads a field that the view of an entry does not have.
- A `Node` rule that reads a field that the cache does not keep: a field of the status other than its conditions, the
  managed fields, or the whole `node`.
- A quarantine taint whose key is not a qualified name, or whose value is not a label value.
- A revalidation test that a revalidation cannot run. See [Rules of the Files](validation-tests.md#rules-of-the-files).

## Apply a Change

The apiserver and the controller-manager read the policies only at their start:

```bash
kubectl apply -f pipelinepolicy.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
```

No component writes a status into a `PipelinePolicy`. Read the logs of the start to check the policies.
