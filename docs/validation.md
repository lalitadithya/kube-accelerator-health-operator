# Validation

## Overview

The validation controller runs active tests on nodes. A `ValidationRequest` names the tests and the nodes. The
controller runs each test in a Job or in the custom resource of a test runner. It records the outcome of each test on
each node in the status of the request.

Three parts of the pipeline create `ValidationRequest`s:

- **The remediation stage** tests an entity after its repair. See [Remediation](remediation.md#validation).
- **The newnode controller** tests each new node before the node accepts workloads. See [New Nodes](#new-nodes).
- **An operator** can create a request by hand, with the trigger `OnDemand`.

### Why Do You Need This?

- **A repair can fail silently**: a node can come back from a reboot with the same bad device.
- **New hardware can be bad**: a new node can have a bad device before its first workload.
- **A passive check sees only some failures**: an active test, such as a diagnostic, finds more.

## How It Works

The controller does these steps for each `ValidationRequest`:

1. It makes a test group for each test on each node. A test with `supportsBatchingNodes` gets one group for all the
   nodes.
2. For a `NewNode` request, it waits for each node to meet the readiness criteria.
3. It creates the test object of the group: a Job or the custom resource of a runner. The timeout of the attempt
   starts at the creation of the object. When the API server refuses the object of a group, the controller starts no
   other group in that reconcile.
4. It checks a test at each change of the conditions of its test object, at its delete, and at the timeout of the test.
5. It records the outcome of the test on each node of the group. After a failure, it tries again, up to `retries`.
6. At the end, it sets the phase of the request to `Succeeded` or `Failed`.

A reconcile writes the status of the request once, at its end, after it creates and deletes the test objects. A start
that fails does not stop this write. The controller keeps the `resourceVersion` of its last write of each request. A
reconcile that reads an older request from the cache ends at once, with no call to the API server. The event of the
write then starts the next reconcile.

The condition `Validated` shows the state of the request:

| Phase | `Validated` | Message |
| --- | --- | --- |
| `Pending` | `False`, `InProgress` | `The tests wait to start` |
| `Running` | `False`, `InProgress` | `The tests run` |
| `Succeeded` | `True`, `Succeeded` | `The request succeeded` |
| `Failed` | `False`, `Failed` | `The request failed` |

When a reconcile fails, the message also has its error, and the controller tries again. For example, a reconcile cannot
read a node, or cannot check an attempt that runs.

A request does not wait for the other requests of its nodes. The controller has 16 workers by default, so the reconciles
of 16 requests run at the same time. The remediation runs one request of a node at a time. The test groups of one
request that share a node run one after the other.

The controller deletes the test object of each finished attempt, in the reconcile after the status records the end of
the attempt. Thus the result is in the request before its test object goes. The request controls its test objects, so
the garbage collector also deletes them with the request. After the controller finds no test object of an ended request,
it reads none again until its restart.

Each test object has the label `accelerator-health.node.x-k8s.io/validation-test`. The controller watches the test
objects of each kind, and reads them from the cache of the controller-manager, not from the API server: the Jobs and the
runner objects with this label. A change of the conditions of a test object starts a reconcile at once, and so does its
delete. Its create and its other changes, such as the measurements of a runner, start no reconcile. A new test object
that the cache does not have yet counts as running for up to one minute.

The controller-manager watches the runner kinds of the `ValidationTest`s that it reads at its start. A runner kind that
the API server does not serve at the start gets no watch. A request with its test fails it, with the result
`the API server does not serve <kind>`. Install the custom resource first, or restart the controller-manager after
the install.

A change of the readiness fields of a node starts a reconcile only of its `NewNode` requests. So does a change of its
`ResourceSlice`s. The delete of a node starts a reconcile of each request of the node that has not ended.

### Test Outcomes

One rule gives the outcome of each test object, a Job or the custom resource of a runner. The `successCondition` of
its `ValidationTest` in `status.conditions` gives `Passed`, and the `failureCondition` gives `Failed`. The message of
the condition becomes the message of the result. A Job test states the conditions of the Job:

```yaml
successCondition:
  type: Complete
  status: "True"
failureCondition:
  type: Failed
  status: "True"
```

The controller reads no pod of a Job, and no exit code or termination message. Thus a Job test applies its own
threshold, and exits with a code other than `0` when the node fails it.

A `passIf` expression of the `ValidationTest` can fail a run that meets its success condition. It reads the `status` of
the test object as the variable `status`:

```yaml
passIf: double(status.busBandwidthGBps) >= 400.0
```

A false result gives `Failed`, and an error of the expression gives `Unknown`. See
[Write a Test Runner](validation-runner.md).

A test with a Pod template is a preflight check: only a `Preflight` rule runs it. A request that names such a test fails
it, with a result that says why.

### Attempts and Failures

An attempt fails with one of these reasons:

| Reason | Description |
| --- | --- |
| `TestFailed` | The test failed. |
| `TestTimeout` | The attempt took longer than the timeout of the test: 30 minutes by default. |
| `NodeReadinessViolation` | A node of a `NewNode` request no longer met its readiness criteria. The retry waits. |
| `NodeDeleted` | Someone deleted a node of the attempt. |
| `BatchMinimumNotMet` | The test could not get `minimumNodesPerBatch` nodes. |

A test that cannot run fails, and its result says why. For example, a test with `plugin` fails: the controller calls no
plugin yet. A node that no longer exists goes into `status.skipped.nodes`. A test that the `batchFailurePolicy`
`Ignore` skips goes into `status.skipped.tests`, and still fails each target with a node group. A readiness criterion
on a field outside the cache fails each test of a `NewNode` request. This applies also to a test that the batch policy
skips.

Each test `Job`, and each pod of a test `Job`, has the label `accelerator-health.node.x-k8s.io/validation-test: "true"`.
The drain does not move such a pod in the test namespace.

A remediation counts a skipped test as a failure: the revalidation did not test the entity.

When the controller ends an attempt early, the request waits until the test object of the attempt is gone. Then it
starts the next attempt on the nodes, or it ends.

### Restarts with a Changed Test

The controller-manager reads the `ValidationTest`s at its start. After a restart, an attempt can need a test that no
longer loads, or that now has another kind. Then the controller cannot check the attempt. It keeps the attempt, and
each reconcile of the request fails with an error, which the message of `Validated` shows. To end the request, do one of
these steps:

- Restore the test as it was, and restart the controller-manager.
- Delete the `ValidationRequest`.

## New Nodes

A `NewNode` rule of a `LifecyclePolicy` tests the new nodes that it matches, before they accept workloads. A new node
joins the cluster with a gate taint, which the kubelet sets at its registration. The newnodegate controller removes the
taint after the tests pass.

### How It Works

1. A node with the gate taint and no condition `NewNodeValidated` is new.
2. The top `NewNode` rule that matches the node, and the value of its `groupBy` label, give its batch.
3. A batch ends after the batch period, at 100 nodes, or at once with no batch period.
4. At the end of a batch, the controller creates the `ValidationRequest` `newnode-<time>` with the nodes as owners.
5. Each node gets the condition `NewNodeValidated` with the status `Unknown`.
6. After the request succeeds, the controller waits for the readiness criteria of the node.
7. It removes the gate taint, and sets `NewNodeValidated` to `True`.

A node of a failed or a deleted request keeps its gate taint, and its condition is `False`. The controller sets the
condition one time, so a gate taint that someone adds again stays.

The condition `NewNodeValidated` has these states:

| Status | Message |
| --- | --- |
| `Unknown` | `Request <name>: new node validation requested` |
| `Unknown` | `Request <name>: the tests passed; waiting for the readiness criterion <name>` |
| `Unknown` | `Request <name>: failed to apply the removal of the gate taint: <error>`. The controller tries again. |
| `True` | `Request <name>: the tests passed, and the gate taint is removed` |
| `True` | `Request <name>: the tests passed, the request skipped the tests <names>, and the gate taint is removed` |
| `False` | `Request <name>:` and the reason of the failure |

### Test a Repaired Node Again

A node of a failed request keeps its gate taint, and `NewNodeValidated` stays `False`. A wait, a restart or a delete of
the request does not start a new test. To test the node again after a repair:

1. Repair the node.
2. Check that the tests of the old request ended: no test pod runs on the node.

   ```bash
   kubectl get pods -A -l accelerator-health.node.x-k8s.io/validation-test=true --field-selector spec.nodeName=<node>
   ```

3. Find the index of `NewNodeValidated` in the conditions of the node. The first condition has the index 0:

   ```bash
   kubectl get node <node> -o jsonpath='{range .status.conditions[*]}{.type}={.status}{"\n"}{end}'
   ```

4. Remove only this condition. The `test` operations stop the patch when the index names another condition:

   ```bash
   kubectl patch node <node> --subresource=status --type=json -p '[{"op": "test", "path": "/status/conditions/<index>/type", "value": "NewNodeValidated"}, {"op": "test", "path": "/status/conditions/<index>/status", "value": "False"}, {"op": "remove", "path": "/status/conditions/<index>"}]'
   ```

5. The node is new again, so the controller creates a new `ValidationRequest` for it. Watch the condition:

   ```bash
   kubectl get node <node> -o jsonpath='{.status.conditions[?(@.type=="NewNodeValidated")].message}'
   ```

### The Gate Taint

The gate taint tells a new node from an old node. Set it in two places:

1. In the kubelet of the new nodes, as a registration taint, such as `--register-with-taints`.
2. In the chart value `controllerManager.newNode.gateTaint`, such as `example.com/new-node=pending:NoSchedule`.

A `NewNode` rule needs the gate taint. With no gate taint, a `NewNode` rule stops the start of the controller-manager.
A `NewNode` rule with `groupBy` also needs a batch period, the chart value `controllerManager.newNode.batchPeriod`.

Set the registration taint only in the pools that a `NewNode` rule selects. A node with the gate taint that no
`NewNode` rule selects gets no request, so it keeps the taint. When a node keeps the gate taint with no condition
`NewNodeValidated`, first compare the node with the `match` of each `NewNode` rule.

The gate taint stops each pod that does not tolerate it, also a pod that the readiness criteria need. For example, the
DRA driver of a criterion must publish the `ResourceSlice` of a gated node. Give such pods a toleration of the exact
gate taint, with its key, its value and its effect:

```yaml
tolerations:
- key: example.com/new-node
  operator: Equal
  value: pending
  effect: NoSchedule
```

Then check on one gated node that its `ResourceSlice` shows:

```bash
kubectl get resourceslices --field-selector spec.nodeName=<node>
```

### Readiness Criteria

A readiness criterion is a CEL expression on the variables `node` and `resourceSlices`. A test of a new node starts
only when the node meets each criterion. The gate taint goes only when the node meets each criterion again:

```yaml
controllerManager:
  newNode:
    readinessCriteria:
    - name: gpu-allocatable
      expression: "resourceSlices.exists(s, s.spec.driver == 'gpu.example.com' && has(s.spec.devices) && size(s.spec.devices) > 0)"
```

A change of a field that a criterion reads wakes the request. Else the controller checks again after 30 seconds. A
criterion on a field outside the cache, such as the managed fields, fails the request.

## Configuration

- For the `LifecyclePolicy` and the flags of the validation, newnode and newnodegate controllers, see
  [Lifecycle Configuration](configuration/lifecycle.md).
- For the `ValidationTest` files, see [ValidationTest Configuration](configuration/validation-tests.md).

## Known Limits

- The controller tests the whole node for a device target. A device validation tests all of the devices of the node.
- A target with a node group fails: the controller tests only nodes.
- The controller calls no test plugin: a test with `plugin` fails.
- The controller does not publish or localize the failures of a request: `publishIncident`, `localizeFaults` and
  `localizeBy` have no effect.
- The controller runs no `Periodic` or `Postflight` rule.
- A node can run the tests of two requests at the same time. For example, a new node in its `NewNode` request can also
  get an `Incident`. Then its remediation starts a request of the node. The kubelet does not start a test pod that
  requests the devices of a test that runs. That attempt fails. A runner test can load the devices of another test. A
  request that an operator creates can also overlap with another request.
