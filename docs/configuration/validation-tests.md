# ValidationTest Configuration

## Overview

A `ValidationTest` is an active test: a Job or the custom resource of a test runner that checks a node, or the Pod
template of a preflight check. It is a YAML file of the API, not a custom resource. The `ValidationRequest`s, the
revalidation policies and the `LifecyclePolicy`s name the tests.

## Put the Tests in ConfigMaps

Each key of a ConfigMap holds one test. List the ConfigMaps in the chart value `validationTests.configMaps`:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: validation-tests
  namespace: kube-accelerator-health-operator
data:
  dcgm-diag-test.yaml: |
    apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: ValidationTest
    metadata:
      name: dcgm-diag-test
    spec:
      template:
        apiVersion: batch/v1
        kind: Job
        spec:
          template:
            spec:
              containers:
              - name: test
                image: registry.example.com/diagnostics:1.0
      successCondition:
        type: Complete
        status: "True"
      failureCondition:
        type: Failed
        status: "True"
      timeout: 30m
      retries: 2
```

```yaml
validationTests:
  configMaps: [validation-tests]
```

The chart mounts each ConfigMap as a folder, with the flag `--validation-test-dirs` of the apiserver and of the
controller-manager. Both start only after each ConfigMap exists. They read the tests once, at their start. After a
change of a test, restart both:

```bash
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
```

[`examples/validationtest.yaml`](../../examples/validationtest.yaml) has a test of each kind.

## Fields

| Field | Default | Description |
| --- | --- | --- |
| `template` | | The object of each run: a `batch/v1` `Job` or the custom resource of a runner. A `v1` `Pod` is a preflight check. |
| `timeout` | `30m` | The longest time of one attempt. At least `1s`. |
| `retries` | `0` | The attempts after a failed attempt, before the run fails: from 0 to 10. |
| `passIf` | | A CEL expression on the variable `status`: the status of the test object of a run. A false result fails a passed run. Not for a Pod. |
| `supportsBatchingNodes` | `false` | True: one run tests all the nodes of a request. Only for a runner, or a Job with a plugin. |
| `minimumNodesPerBatch` | `1` | The smallest number of nodes in one run. |
| `batchFailurePolicy` | `Fail` | `Fail` fails the request when it has too few nodes. `Ignore` skips the test, and records it in `status.skipped.tests`. |
| `nodesPath` | | The list field under `spec` of a runner that gets the node names. Only for a runner. |
| `successCondition` | | The condition in `status.conditions` of the test object that tells that the run passed. Needed for a Job and a runner. |
| `failureCondition` | | The condition in `status.conditions` of the test object that tells that the run failed. Needed for a Job and a runner. |
| `envPatterns` | | The glob patterns of the variables of a workload that a preflight check copies. |
| `volumeMountPatterns` | | The glob patterns of the volume mounts of a workload that a preflight check copies. |
| `plugin` | | The plugin of a test that is not Kubernetes native. The validation controller calls no plugin yet, so a request that names the test fails it. |

### Job Tests

The core sets these fields over the template of a Job:

- The name `<request>-<group>-<attempt>`, and the namespace of the release.
- The node of the run in `spec.nodeName` of the pod, and `restartPolicy: Never`.
- `activeDeadlineSeconds` from the timeout.
- A toleration of each taint with the effect `NoExecute`.
- `backoffLimit: 0`, and no TTL after the end.
- The `PriorityClass` of the `ValidationRequest`, when it has one.

A Job runs on one node, so it takes no `nodesPath`, and `supportsBatchingNodes` only with a plugin. A Job test states the conditions of
its outcome: `Complete` for `successCondition`, and `Failed` for `failureCondition`. See
[Validation](../validation.md#test-outcomes).

### Pod Templates

A test with a Pod template is a preflight check: the preflight webhook adds its containers to the pods of a workload.
Only a `Preflight` rule can name it. It takes no `nodesPath`, `successCondition`, `failureCondition` or `passIf`. See
[Preflight](../preflight.md).

### Runner Tests

A runner template needs `nodesPath`, `successCondition` and `failureCondition`. See
[Write a Test Runner](../validation-runner.md).

### The passIf Expression

A Job or a runner test can have a `passIf` expression. The variable `status` has the `status` of the test object of
the run, as the Job controller or the runner wrote it. The expression runs only on a run that meets its
`successCondition`:

```yaml
passIf: double(status.busBandwidthGBps) >= 400.0
```

A false result gives the outcome `Failed`, with the message `the status does not match passIf`. An error of the
expression gives the outcome `Unknown`.

## Rules of the Files

The apiserver and the controller-manager check each file at their start. Each error stops the start:

- A field that the API does not have, or a second YAML document in a file.
- A template that is not a valid object.
- A Job or a Pod with a field that the API does not have.
- A Job test with no `successCondition` or `failureCondition`, with `nodesPath`, or with `supportsBatchingNodes` and
  no `plugin`.
- A Pod test with `nodesPath`, `successCondition`, `failureCondition` or `passIf`.
- Two tests with one name.
- A timeout under 1 second, more than 10 retries, or a glob pattern that does not parse.
- A rule that names a test of no file. A revalidation policy or a `NewNode` rule stops the controller-manager. A
  `Preflight` rule stops the apiserver.
- A revalidation policy, or a `NewNode`, `Periodic` or `Postflight` rule, that names a test with a Pod template. A
  revalidation policy stops both. A `LifecyclePolicy` rule stops the controller-manager.
- A revalidation policy that names a test of more than one node in a run: a revalidation tests one node. It stops both.
- A revalidation policy or a `NewNode` rule that names a test that the validation controller cannot run: a test with a
  plugin, or a runner kind that the API server does not serve or that is cluster-scoped. It stops the
  controller-manager. The `Periodic` and `Postflight` rules do not run, so the start does not check them.
- A `NewNode` rule that names a test of more than one node with no batch period. It stops the controller-manager.
- A `NewNode` rule that names a test of more than 100 nodes, the size of the largest batch. It stops the
  controller-manager.

The loader skips the files whose names start with `..`. The kubelet adds such files to the folder of a ConfigMap.
