# Write a Test Runner

## Overview

A test runner runs a validation test that a Job cannot run, such as a rack test. The runner is a controller of your own
with a custom resource. The validation controller creates one object of the custom resource for each attempt of a test.
Your runner runs the test, and reports the outcome in the conditions of the object.

### Why Do You Need This?

- **Tests of many nodes**: a collective test runs once on all the nodes of a batch, not once on each node.
- **Tests of your own tools**: a certification suite can run in your own controller.
- **One contract**: the validation controller creates, checks and deletes the objects in the same way for each runner.

## How It Works

1. A `ValidationTest` has the template of your custom resource, and the fields of a runner.
2. For each attempt, the validation controller copies the template, and sets the nodes of the attempt at `nodesPath`.
3. It creates the object in the namespace of the release, with the `ValidationRequest` as its controller and the label
   `accelerator-health.node.x-k8s.io/validation-test`.
4. Your runner runs the test on the nodes, and sets a condition of the object.
5. The validation controller watches the object, and checks it at each change of its conditions and at its delete.
   The `successCondition` gives `Passed`, and the `failureCondition` gives `Failed`. A `passIf` expression on the
   `status` of the object can fail a passed run.
6. At the end of the attempt or at its timeout, the validation controller deletes the object.

The name of an object is `<request>-<group>-<attempt>`. The message of the condition becomes the message of the result.

The `ValidationRequest` of a revalidation has `spec.incidentRef`: the `Incident` that started it. The API group of the
reference is the group that serves the Incidents: `accelerator-health.node.x-k8s.io` when the Incidents are custom
resources, and `api.accelerator-health.node.x-k8s.io` when the apiserver keeps them in its database. A request of new
nodes or of a user has no reference. The owner reference of the object names its `ValidationRequest`. Get that
request, and then its `Incident`, to read the failure of a revalidation.

## The ValidationTest of a Runner

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: validation-tests
  namespace: kube-accelerator-health-operator
data:
  nccl-all-reduce.yaml: |
    apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: ValidationTest
    metadata:
      name: nccl-all-reduce
    spec:
      template:
        apiVersion: certification.example.com/v1alpha1
        kind: Certification
        spec:
          suite: nccl-all-reduce
      nodesPath: spec.target.nodeNames
      successCondition:
        type: Succeeded
        status: "True"
      failureCondition:
        type: Failed
        status: "True"
      passIf: double(status.busBandwidthGBps) >= 700.0
      supportsBatchingNodes: true
      minimumNodesPerBatch: 2
      batchFailurePolicy: Ignore
      timeout: 90m
      retries: 2
```

| Field | Description |
| --- | --- |
| `template` | The object of each attempt. Its `apiVersion` and `kind` name your custom resource. |
| `nodesPath` | The list field under `spec` that gets the node names, such as `spec.target.nodeNames`. |
| `successCondition` | The type and the status of the condition of a passed test. |
| `failureCondition` | The type and the status of the condition of a failed test. |
| `passIf` | A CEL expression on the `status` of the object, which a passed run must also match. |
| `supportsBatchingNodes` | True: one object tests all the nodes of the request. |
| `minimumNodesPerBatch` | The smallest number of nodes in one run. |
| `batchFailurePolicy` | `Fail` or `Ignore`: what the controller does when the request has too few nodes. |
| `timeout` | The longest time of one attempt: 30 minutes by default. |
| `retries` | The attempts after a failed attempt. |

A runner template needs `nodesPath`, `successCondition` and `failureCondition`. A Job needs the two conditions too, with
no `nodesPath`. See [ValidationTest Configuration](configuration/validation-tests.md).

## Rules of a Runner

- **Use a CRD with a schema**: the validation controller creates each object with strict field validation. A field of
  the template that your CRD does not have fails the test.
- **Report once**: set the success condition or the failure condition once, at the end of the test.
- **Report the measurements in the status**: a `passIf` expression reads the `status` of the object, such as
  `status.busBandwidthGBps`. Write the measurements before the success condition, or in the same update. An update
  that does not change the conditions starts no reconcile, so the controller reads the status at the change of the
  conditions.
- **Handle a delete**: the validation controller deletes the object at the timeout, or when it ends the attempt early.
  Stop the test, and free the nodes.
- **Use the namespace of the release**: the objects are in the namespace of the release, the flag `--test-namespace` of
  the controller-manager.
- **Label the pods of the test**: create the pods of a test in the namespace of the release, with the label
  `accelerator-health.node.x-k8s.io/validation-test: "true"` in each pod template. A drain skips only such pods. The
  label of the runner object does not protect its pods.

The request does not use the nodes of an attempt again, and does not end, until its object is gone. Thus a runner that
keeps the object with a finalizer holds the request.

## RBAC

The validation controller needs the rights to create and delete your objects. The cache of the controller-manager
needs the rights to list and watch them. Give these rights with a `ClusterRole` with the label
`accelerator-health.node.x-k8s.io/aggregate-to-validation: "true"`. The chart binds the aggregated rules to the
validation controller and to the controller-manager in the namespace of the release:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: validation-certification-runner
  labels:
    accelerator-health.node.x-k8s.io/aggregate-to-validation: "true"
rules:
- apiGroups: ["certification.example.com"]
  resources: ["certifications"]
  verbs: ["list", "watch", "create", "delete", "patch"]
```

Without the rights to list and watch, the cache of the controller-manager cannot sync the kind. Then the
controller-manager stops 2 minutes after the start of its controllers, with an error that names the kind.

Your runner itself needs the rights to read the objects, and to write their status. To read the `Incident` of a
revalidation, it also needs `get` on `validationrequests` and on `incidents`. Give `get` on `incidents` in the group
that serves the Incidents.

## Known Limits

- The validation controller calls no plugin of a `ValidationTest`. The field `plugin` makes the test fail.
- The validation controller does not use the conditions `EnvironmentReady` and `EnvironmentReleased` of a test group.
  It does not use the `patch` of a test group.
