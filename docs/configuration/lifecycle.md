# Lifecycle Configuration

## Overview

The validation controller runs the tests of the `ValidationRequest`s. The newnode controller creates the requests of the
new nodes. The newnodegate controller removes their gate taint after the tests pass. A `LifecyclePolicy` holds the
rules that test nodes outside of an incident. This document describes the policy, the values of the new nodes, and the
flags of the three controllers. See [Validation](../validation.md) for how it works.

## The LifecyclePolicy

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: LifecyclePolicy
metadata:
  name: gpu-nodes
spec:
  rules:
  - name: new-nodes
    trigger: NewNode
    match:
      all:
      - kind: Node
        expression: "'example.com/accelerator' in node.metadata.labels"
    tests:
    - name: dcgm-diag-test
    groupBy: example.com/rack
```

| Field | Description |
| --- | --- |
| `name` | The name of the rule in the logs and the metrics: at most 63 lowercase letters, digits and dashes. |
| `priority` | The priority of the rule. Of the rules of a trigger that match, the rule with the highest priority decides. |
| `trigger` | When the rule runs its tests: `NewNode`, `Preflight`, `Periodic` or `Postflight`. |
| `match` | The condition of the rule. `NewNode` and `Periodic` rules use `Node` conditions. `Preflight` and `Postflight` rules use `Pod` conditions. |
| `tests` | The names of 1 to 16 `ValidationTest`s. Only a `Preflight` rule can name a test with a Pod template. |
| `groupBy` | A node label key that groups the nodes, such as the nodes of a rack. Only for `NewNode` and `Periodic`. |
| `interval` | The time between two runs, at least `1h`. Only for `Periodic`, and required there. |
| `gangDiscovery` | How the core finds the gang of a pod. Only for `Preflight` and `Postflight`. See [Preflight Configuration](preflight.md). |

The rules of all the policies have one order: the highest priority first, then the name of the policy, then the place
of the rule. For a trigger, the first rule of the trigger that matches decides. A rule that fails to evaluate does not
match, but the error names it.

### The Triggers

| Trigger | What it does |
| --- | --- |
| `NewNode` | Tests the new nodes that the rule matches, before they accept workloads. |
| `Preflight` | Adds checks to the pods that the rule matches, before they start. See [Preflight](../preflight.md). |
| `Periodic` | Not run yet. The controller-manager reads the rule, but runs no test for it. |
| `Postflight` | Not run yet. The controller-manager reads the rule, but runs no test for it. |

### The Variables of a NewNode Rule

A `NewNode` rule reads the variable `node`, and also the variables and the functions of the readiness criteria:

- `resourceSlices`: the `ResourceSlice`s of the node.
- `quantity()`: a Kubernetes quantity, such as `quantity(node.status.allocatable['example.com/gpu'])`.
- `now()`: the time of the evaluation.

A `NewNode` rule can read the status of the `Node`. The cache never keeps the managed fields, so a rule or a readiness
criterion on them stops the start.

## New Nodes

```yaml
controllerManager:
  newNode:
    gateTaint: example.com/new-node=pending:NoSchedule
    batchPeriod: 2m
    readinessCriteria:
    - name: gpu-allocatable
      expression: "resourceSlices.exists(s, s.spec.driver == 'gpu.example.com' && has(s.spec.devices) && size(s.spec.devices) > 0)"
```

| Value | Flag | Description |
| --- | --- | --- |
| `gateTaint` | `--new-node-gate-taint` | The gate taint of the new nodes, as `key=value:effect` or `key:effect`. The effect is `NoSchedule` or `NoExecute`. |
| `batchPeriod` | `--new-node-batch-period` | The batch period of the new nodes, from `0s` to `1h`. With no value, each new node gets a request of its own. |
| `readinessCriteria` | `--readiness-config` | The readiness criteria of the new nodes. The chart writes them to the ConfigMap `readiness-criteria`. |

These rules apply:

- A `NewNode` rule needs the gate taint. Only this taint tells a new node from an old node. With no gate taint, a
  `NewNode` rule stops the start of the controller-manager.
- A `NewNode` rule with `groupBy` needs a batch period. With no batch period, it stops the start.
- `groupBy` is a label key, such as `example.com/rack`. A key that is not a qualified name stops the start of the
  apiserver and of the controller-manager.
- A `NewNode` rule that names a test of more than one node needs a batch period. A batch holds at most 100 nodes, so a
  test of more nodes stops the start. See [Rules of the Files](validation-tests.md#rules-of-the-files).
- The kubelet of each new node must set the gate taint at its registration, such as with `--register-with-taints`.
  Set it only in the pools that a `NewNode` rule selects. Else a new node keeps the taint.
- The pods that the readiness criteria need, such as the pods of a DRA driver, must tolerate the exact gate taint. See
  [The Gate Taint](../validation.md#the-gate-taint).

### Readiness Criteria

A criterion has a name and a CEL expression on the variables `node` and `resourceSlices`. A node meets the criteria
when each criterion returns `true`, in the order of the list:

| Field | Description |
| --- | --- |
| `name` | The name of the criterion in the logs and in the condition: at most 63 lowercase letters, digits and dashes. |
| `expression` | A CEL expression that returns a bool: at most 4,096 characters. |

The list has at most 16 criteria. These errors stop the start: two criteria with one name, a criterion that does not
compile, and a criterion out of these limits. With no criterion, a test of a new node starts at once.

A criterion that reads `resourceSlices` only through a test of the driver keeps few `ResourceSlice`s in the cache:

```text
resourceSlices.exists(s, s.spec.driver == 'gpu.example.com' && has(s.spec.devices) && size(s.spec.devices) > 0)
```

## Tests

| Value | Flag | Default | Description |
| --- | --- | --- | --- |
| The namespace of the release | `--test-namespace` | The namespace of the pod | The namespace of the test objects. |
| `validationTests.configMaps` | `--validation-test-dirs` | | The folders of the `ValidationTest`s. |

## Flags

| Flag | Chart value | Default | Description |
| --- | --- | --- | --- |
| `--validation-qps` | `controllerManager.validation.qps` | `700` | The QPS of the client of the validation controller. |
| `--validation-burst` | `controllerManager.validation.burst` | `1400` | The burst of the client of the validation controller. |
| `--validation-concurrent-reconciles` | `controllerManager.validation.concurrentReconciles` | `16` | The reconciles of the validation controller that run at the same time. |
| `--newnode-qps` | `controllerManager.newNode.qps` | `200` | The QPS of the client of the newnode controller. |
| `--newnode-burst` | `controllerManager.newNode.burst` | `400` | The burst of the client of the newnode controller. |
| `--newnodegate-qps` | `controllerManager.newNodeGate.qps` | `300` | The QPS of the client of the newnodegate controller. |
| `--newnodegate-burst` | `controllerManager.newNodeGate.burst` | `600` | The burst of the client of the newnodegate controller. |
| `--newnodegate-concurrent-reconciles` | `controllerManager.newNodeGate.concurrentReconciles` | `16` | The reconciles of the newnodegate controller that run at the same time. |

The newnode controller keeps its batches of new nodes in memory, so it runs one reconcile at a time. It has no flag of
concurrent reconciles.

## Metrics

| Metric | Description |
| --- | --- |
| `accelerator_health_validation_requests_completed_total` | The `ValidationRequest`s that ended, by status: `success` or `failure`. |
| `accelerator_health_new_node_batches_total` | The tries to end a batch of new nodes. |
| `accelerator_health_new_node_batch_size` | The nodes of each batch. |

See [Metrics](../METRICS.md#lifecycle).
