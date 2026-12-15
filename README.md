# kube-accelerator-health-operator

> [!CAUTION]
> Do not use this prototype in production. AI tools generated the code and the
> documentation of this prototype.

This project is a prototype of a common health and remediation pipeline for
accelerators, such as GPUs, in Kubernetes. When a node or a device of a node
fails, the pipeline quarantines the node. Then it moves the workloads off the
node, or off the failed device, and asks for a repair.

## How it works

The pipeline has four components:

1. The **router** receives incidents from health checks through a gRPC API. An
   incident shows that a node or a device of a node failed. It also gives the
   steps to repair the node or the device. The impact of the incident
   identifies the node or the device. For a device, the impact also gives the
   node that has the device. The router writes the incidents of each node to an
   `Incident` resource. The `Incident` has the name of the node.
2. The **quarantine controller** uses the rules of the QuarantinePolicies to
   quarantine the node of the failure. For example, it cordons the node. Then
   no new pods start on the node. For a failure of a device, the quarantine
   controller also quarantines the full node, as NVSentinel does.
3. The **drainer** uses the rules of the DrainPolicies to move the workloads
   off the quarantined node. If all of the open failures of the node are
   failures of devices, the drain is partial. A partial drain moves only the
   pods that use the failed devices. The pod device mapper of NVSentinel shows
   the devices of each pod.
4. The **remediation controller** uses the rules of the RemediationPolicies to
   ask for a repair of the drained node or device. It creates a
   RemediationRequest. A remediation plugin does the repair, for example a
   reboot of the node or a reset of a GPU.
5. After the repair of a node, the remediation controller tests the node
   again. It creates a ValidationRequest with the tests of its rule, and the
   lifecycle controller runs the tests. If the rule has no tests, the node
   passes immediately. After the repair of a device, the remediation controller
   does not test the node.
6. When no failure of the node is open and the node passed its tests, the
   quarantine controller removes the quarantine. It removes only the cordon,
   the taints, and the labels that the quarantine added. The node has no tests
   after the repair of a device, or when it had no repair. Then the quarantine
   controller removes the quarantine when no failure of the node is open.

The quarantine controller, the drainer, and the remediation controller record
their progress in the status of the `Incident`.

The **lifecycle controller** tests nodes outside of a failure. It runs the
tests of each ValidationRequest on the nodes of the request. Then it records
the results in the status of the request. A ValidationTest gives the workload
of a test. The lifecycle controller runs a Job or a Pod itself. A test runner,
such as NVCRE, runs its own custom resource.

The lifecycle controller will also request tests for the nodes that join the
cluster, as the LifecyclePolicies tell. Its webhook server will add preflight
checks to the pods of workloads before they start. It will find the pods of
each workload that start together, with the scheduler that the
LifecyclePolicies give.

The router receives incidents through the `IncidentServiceV1` API in
[`proto/v1/incident.proto`](proto/v1/incident.proto).

## Limits of the prototype

- The pipeline does not accept failures of a group of nodes.
- The router accepts an incident only when its impact identifies a node or a
  device of a node:
  - For a node, the `componentKind` must be `node`, and the identifier must be
    the node name.
  - For a device, the `scope` must be `DEVICE`. The `node` must be the name of
    the node that has the device. The `componentKind` is the kind of the
    device, for example `GPU`.

  If a batch contains another impact, the router rejects the full batch with
  the error `InvalidArgument`.
- The drainer cannot use the drain modes `EvictionRequest` and `External`, or
  `podScope: DevicePods`.
- A partial drain needs the pod device mapper. The drainer uses the kinds of
  devices of the pod device mapper. If a failed device is of a different kind,
  the drainer drains the full node.
- The drainer does one drain for each `Incident`. If a failure starts during a
  partial drain, the drainer adds the pods of the new device to the drain. If
  the new failure is of the full node, the drainer moves all of the pods of the
  node. After the drain ends, the drainer does not move the pods of a new
  failure.
- The remediation controller uses only the first step of the recovery ladder
  of a failure. It does not apply a time limit to a RemediationRequest. If the
  node fails its tests after the repair, the remediation controller does not
  try the next step.
- The remediation controller does one repair for each `Incident`. If two or
  more devices of a node fail, it repairs only one of the devices.
- This project has no remediation plugin.
- The lifecycle controller does not read the LifecyclePolicies, and it does
  not request tests for new nodes. Its webhook server admits all pods without
  changes, and no webhook configuration sends pods to it.
- The lifecycle controller runs each test on one node at a time. It does not
  test node groups, and it does not call plugins. A request for a node group,
  or for a test with a plugin, fails. The outcome of the test is `Unknown`. A
  test that needs two or more nodes in a run follows its `batchFailurePolicy`.
- Two ValidationRequests can run tests on the same node at the same time.
- The lifecycle controller does not use the fields `publishIncident`,
  `localizeFaults`, and `localizeBy` of a ValidationRequest. A failed test
  does not cause a quarantine.
- If the node fails its tests after the repair, the quarantine stays. To return
  the node to service, uncordon the node manually.
- No component deletes an `Incident` yet. After the quarantine controller
  removes a quarantine, delete the `Incident` of the node. Otherwise, a new
  failure of the node uses the drain, the repair, and the tests of the earlier
  failures.

## API

The custom resources are in the API group `accelerator-health.node.x-k8s.io`,
version `v1alpha1`. The Go types are in [`apis/v1alpha1`](apis/v1alpha1). The
[`examples`](examples) folder has an example of each resource:

| Kind | Example | Purpose |
| --- | --- | --- |
| `Incident` | [`incident.yaml`](examples/incident.yaml) | The open failures of a node. The router writes it. |
| `QuarantinePolicy` | [`quarantinepolicy.yaml`](examples/quarantinepolicy.yaml) | How to prevent new workloads on a failed node, and the circuit breakers that limit the number of quarantines. |
| `DrainPolicy` | [`drainpolicy.yaml`](examples/drainpolicy.yaml) | How to move the workloads off a quarantined node. |
| `DrainRequest` | [`drainrequest.yaml`](examples/drainrequest.yaml) | A request to a drain plugin, such as the Slinky drainer, to drain a node. |
| `RemediationPolicy` | [`remediationpolicy.yaml`](examples/remediationpolicy.yaml) | Which nodes to repair, and the tests that a node must pass before it returns to service. |
| `RemediationRequest` | [`remediationrequest.yaml`](examples/remediationrequest.yaml) | One repair attempt on a node. A remediation plugin does the repair. |
| `ValidationTest` | [`validationtest.yaml`](examples/validationtest.yaml) | A test that runs a workload on a node or a group of nodes to find failures. |
| `ValidationRequest` | [`validationrequest.yaml`](examples/validationrequest.yaml) | A request to run tests on nodes and groups of nodes, and the results of the tests. |
| `LifecyclePolicy` | [`lifecyclepolicy.yaml`](examples/lifecyclepolicy.yaml) | When to run tests outside of a failure: on idle nodes, on new nodes, and before and after workloads. It also gives the scheduler that groups the pods of a workload. |

The examples of the policies and of the tests use the default configuration of
[NVSentinel](https://github.com/NVIDIA/NVSentinel). The development environment
has no GPUs. For this reason,
[`validationtest-simulated.yaml`](examples/validationtest-simulated.yaml) has a
simulated `dcgm-diag-test`, which passes immediately.

The policies hold all of the configuration of the pipeline. If a policy does
not specify an action, the pipeline does not do it. The controllers read their
policies only when they start. The lifecycle controller also reads the
ValidationTests only when it starts. After you change a policy or a test,
restart the controller that uses it.

## Development environment

The development environment is a [kind](https://kind.sigs.k8s.io/) cluster with
one control plane node and two worker nodes. [Tilt](https://tilt.dev/) builds
the images and deploys these components:

- The router, the quarantine controller, the drainer, the remediation
  controller, and the lifecycle controller. They operate on the control plane
  node. The Helm chart in
  [`deploy/kube-accelerator-health-operator`](deploy/kube-accelerator-health-operator)
  deploys them. Tilt uses the default values of the chart. These values are
  for the development environment.
- A health check client on each worker node, from
  [`test/health-check-client`](test/health-check-client). The client reads an
  annotation on its node, and sends the incident in the annotation to the
  router.
- The [example DRA driver](https://github.com/kubernetes-sigs/dra-example-driver)
  of Kubernetes, in the namespace `dra-example-driver`. It publishes eight
  simulated GPUs on each worker node, with the DeviceClass `gpu.example.com`.
- The pod device mapper of [NVSentinel](https://github.com/NVIDIA/NVSentinel)
  on each worker node. The Helm chart deploys it from the image of NVSentinel.
  It writes the devices of each pod to the annotation
  `dgxc.nvidia.com/devices` of the pod. The drainer reads the annotation to
  find the pods of a failed device. The Helm value
  `podDeviceMapper.partialRemediationEntityTypes` gives the kinds of devices
  that the pod device mapper records. Its default has one kind, `GPU`: the
  GPUs of the example DRA driver. For NVIDIA GPUs, replace it with the default
  of NVSentinel, which
  [`values.yaml`](deploy/kube-accelerator-health-operator/values.yaml) shows.

### Prerequisites

Install these tools:

- [Docker](https://docs.docker.com/get-docker/)
- [kind](https://kind.sigs.k8s.io/)
- [ctlptl](https://github.com/tilt-dev/ctlptl)
- [Tilt](https://tilt.dev/)
- [Helm](https://helm.sh/)
- [kubectl](https://kubernetes.io/docs/tasks/tools/)

### Start the environment

Start the environment:

```bash
make dev-env
```

This command creates the kind cluster `kind-accelerator-health` and a local
image registry. It sets the kubectl context to the cluster, and it starts Tilt.

The Tilt UI is at <http://localhost:10350>. Tilt forwards the gRPC API of the
router to `localhost:50051`. When you change the code, Tilt builds and deploys
the components again.

> [!NOTE]
> Tilt deploys only to the cluster `kind-accelerator-health`. It does not use
> other kubectl contexts.

### Simulate failures

The procedures in this section simulate two failures:

- [Simulate a node failure](#simulate-a-node-failure): the node
  `accelerator-health-worker` fails, and it must reboot. A training workload
  operates on this node.
- [Simulate a device failure](#simulate-a-device-failure): one GPU of the node
  `accelerator-health-worker2` fails, and it must reset. An inference workload
  operates on this node.

First, do the steps in [Prepare the simulations](#prepare-the-simulations).
Then you can do the two simulations in any sequence.

### Prepare the simulations

The two simulations use the same policies and the same workloads.

#### 1. Apply the policies

The controllers read their policies only when they start. For this reason, you
must restart the controllers after you apply the policies.

The rule `post-reboot-validation` of the RemediationPolicy gives the test
`dcgm-diag-test`. The node must pass this test after its repair. The
development environment has no GPUs. For this reason, you apply the simulated
`dcgm-diag-test` of
[`validationtest-simulated.yaml`](examples/validationtest-simulated.yaml).
This test passes immediately. The lifecycle controller reads the
ValidationTests only when it starts.

1. Apply the example policies, and the simulated test.
2. Restart the quarantine controller, the drainer, the remediation controller,
   and the lifecycle controller.
3. Wait until the new pods are ready.

```bash
kubectl apply -f examples/quarantinepolicy.yaml -f examples/drainpolicy.yaml -f examples/remediationpolicy.yaml -f examples/validationtest-simulated.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/quarantine deployment/drainer deployment/remediation deployment/lifecycle
kubectl -n kube-accelerator-health-operator rollout status deployment/quarantine deployment/drainer deployment/remediation deployment/lifecycle
```

> [!IMPORTANT]
> Wait until the restart is complete before you send a fault. A drainer or a
> remediation controller that started before its policy existed does not drain
> or repair a node.

If a rule of a policy is not correct, the controller does not start. The log of
the controller shows the policy and the rule.

#### 2. Create the workloads

The DrainPolicy has a rule for each pool of nodes. Each rule has its own pod
policies:

- The rule `training` immediately evicts the pods that have the label
  `example.com/drain-mode: immediate` in the namespaces `training-*`.
- The rule `inference` immediately evicts the pods in the namespaces
  `inference-*`.
- The rule `default` applies to the other nodes. It waits until the pods stop.
  This is the default behavior of NVSentinel.

The workloads use the simulated GPUs of the example DRA driver. Each worker
node has eight GPUs:

- The training workload, in
  [`training-workload.yaml`](examples/training-workload.yaml), has one pod.
  The pod requests all of the GPUs of its node. The Deployment of the pod has a
  node affinity for the pool `training`.
- The inference workload, in
  [`inference-workload.yaml`](examples/inference-workload.yaml), has four
  pods. Each pod requests one GPU. The pods operate only on the nodes of the
  pool `inference`.

Do these steps:

1. Add `accelerator-health-worker` to the pool `training`, and
   `accelerator-health-worker2` to the pool `inference`.
2. Apply the workloads.
3. Wait until the pods of the workloads are ready.

```bash
kubectl label node accelerator-health-worker example.com/pool=training
kubectl label node accelerator-health-worker2 example.com/pool=inference
kubectl apply -f examples/training-workload.yaml -f examples/inference-workload.yaml
kubectl -n training-demo rollout status deployment/trainer
kubectl -n inference-demo rollout status deployment/inference-server
```

The training pod uses the eight GPUs of `accelerator-health-worker`. The four
inference pods use four GPUs of `accelerator-health-worker2`.

Within 30 seconds, the pod device mapper writes the GPUs of each pod to the
annotation `dgxc.nvidia.com/devices` of the pod. Show the annotations:

```bash
kubectl -n training-demo get pods -o jsonpath='{range .items[*]}{.metadata.name}: {.metadata.annotations.dgxc\.nvidia\.com/devices}{"\n"}{end}'
kubectl -n inference-demo get pods -o jsonpath='{range .items[*]}{.metadata.name}: {.metadata.annotations.dgxc\.nvidia\.com/devices}{"\n"}{end}'
```

```text
trainer-78bc4b7b-2dd4h: {"devices":{"gpu.example.com":["gpu-00def286-10c8-2ec5-79b6-08ce04fbbfc9","gpu-05bb73e4-0816-649e-2f35-1562318aa9a0","gpu-11dde291-0ae4-cf03-70eb-9370b29a5ab3","gpu-1c4a5182-9b55-9e55-e662-8b82c2e56773","gpu-4276340c-21f4-0784-354f-0b4b4015df79","gpu-8ef05147-a117-0537-41ae-cfbcef33c506","gpu-c7ced83e-1016-cb9b-2b14-3947ed2b35c7","gpu-f3726a62-c9a8-237e-d918-2e510d2a0c75"]}}
inference-server-665569d64b-9p487: {"devices":{"gpu.example.com":["gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4"]}}
inference-server-665569d64b-fndcr: {"devices":{"gpu.example.com":["gpu-ebd5464e-f32e-b14e-192c-238f1b3bdada"]}}
inference-server-665569d64b-ld944: {"devices":{"gpu.example.com":["gpu-4aba3ebb-ac75-751f-875c-d7035cb3826f"]}}
inference-server-665569d64b-w4m5b: {"devices":{"gpu.example.com":["gpu-deaf25c3-bf5c-e3b2-2cae-622521b9c609"]}}
```

The values are the attribute `uuid` of each GPU, in the ResourceSlice of the
node.

### Simulate a node failure

In this procedure, you simulate a failure of the worker node
`accelerator-health-worker`. The training workload operates on this node. These
events occur:

1. The router writes the failure to the `Incident` of the node.
2. The quarantine controller cordons the node.
3. The drainer evicts the training workload. The new pod of the training
   workload waits, because no other node has eight free GPUs.
4. The remediation controller asks a remediation plugin to reboot the node.
5. The remediation controller asks the lifecycle controller to test the node
   again. The node passes the test.
6. You report the end of the failure. The quarantine controller uncordons the
   node, and the training workload starts on the node again.

#### 1. Send a fault

1. Open two more terminals.
2. In the first terminal, monitor the node:

   ```bash
   kubectl get node accelerator-health-worker -w
   ```

3. In the second terminal, monitor the pods of the workload:

   ```bash
   kubectl -n training-demo get pods -o wide -w
   ```

4. Add an incident annotation to the node:

   ```bash
   kubectl annotate node accelerator-health-worker --overwrite \
     health-check-client/incident='{"reason":"DeviceFellOffBus","status":"CRITICAL","recoveryLadder":[{"scope":"NODE","suggestedAction":"REBOOT"}]}'
   ```

The annotation contains an incident in JSON format. The format is the
`Incident` message of the `IncidentServiceV1` API. This incident is critical.
Its recovery ladder has one step: a reboot of the node.

When the annotation changes, the health check client on the node sends the
incident to the router. If the incident has no `agent`, the client uses the
agent `health-check-client`. If the incident has no `impact`, the client uses
the node as the impact:
`{"scope":"NODE","componentKind":"node","name":"<node>","node":"<node>"}`.

#### 2. Monitor the quarantine

After some seconds, the status of the node changes to
`Ready,SchedulingDisabled`. These events occur:

- The router writes the incident to the `Incident` of the node, as an entry of
  the type `NodeFailed`. A `WARNING` incident gives an entry of the type
  `NodeDegraded`.
- The rule `fatal-failures` of the QuarantinePolicy matches the entry. As a
  result, the quarantine controller cordons the node.
- The quarantine controller records the quarantine in the status of the
  `Incident`.

Show the `Incident`:

```bash
kubectl get incident accelerator-health-worker -o yaml
```

```yaml
spec:
  incidents:
  - impact:
    - reasons:
      - DeviceFellOffBus
      recoveryLadder:
      - action: REBOOT
        scope: NODE
      selector:
        kind: Node
        match: accelerator-health-worker
    message: health-check-client reported DeviceFellOffBus
    status: "True"
    type: NodeFailed
status:
  conditions:
  - type: Quarantined
    status: "True"
    reason: Succeeded
    message: Quarantined by the rules gpu-nodes/fatal-failures
  - type: Drained
    status: "False"
    reason: InProgress
    message: Draining the node with the rule set gpu-nodes/training
  drain:
    ruleSet: gpu-nodes/training
    startTime: "2026-12-15T10:13:36Z"
    state: Running
  quarantine:
    cordoned: true
```

The drain starts immediately after the quarantine. The rule `training` of the
DrainPolicy controls the drain. This rule has the highest priority of the rules
that match the node.

#### 3. Monitor the eviction

The drainer evicts the training pod immediately. In the second terminal, you see
these changes:

- The pod on `accelerator-health-worker` changes to `Terminating`.
- A new training pod is `Pending`. It cannot start on
  `accelerator-health-worker2`, because the inference pods use four of the GPUs
  of that node.

The inference pods on `accelerator-health-worker2` do not change.

The `sleep` command does not stop when it gets the signal SIGTERM. For this
reason, the pod stops at the end of its grace period, after 30 seconds.

Wait until the drainer records the end of the drain. The drain ends
approximately one minute after the fault.

```bash
kubectl wait incident/accelerator-health-worker --for=condition=Drained --timeout=5m
kubectl get incident accelerator-health-worker -o jsonpath='{.status.drain}{"\n"}'
```

```json
{"ruleSet":"gpu-nodes/training","startTime":"2026-12-15T10:13:36Z","state":"Succeeded"}
```

#### 4. Monitor the remediation

After the drain, the remediation controller selects the repair for the node:

1. It compares the failure and the node with the rules of the
   RemediationPolicy.
2. It uses the rule with the highest priority that matches. In this procedure,
   the rule is `post-reboot-validation`. This rule matches a failure with a
   reboot in its recovery ladder.
3. The controller creates a RemediationRequest for the first step of the
   recovery ladder: `REBOOT`.

Show the RemediationRequest after the remediation starts:

```bash
kubectl wait incident/accelerator-health-worker --for=jsonpath='{.status.remediation.state}'=Running --timeout=1m
kubectl get remediationrequests
```

```
NAME                           ENTITY                      ACTION   ACCEPTED   SUCCEEDED   AGE
accelerator-health-worker-a1   accelerator-health-worker   REBOOT                          20s
```

While the request is in progress, the condition `Remediated` of the `Incident`
is `False`, with the reason `InProgress`.

The development environment has no remediation plugin. For this reason, you
must do the work of the plugin. Set the conditions of the request to show that
the plugin accepted the request, and that the reboot is complete:

```bash
kubectl patch remediationrequest accelerator-health-worker-a1 --subresource=status --type=merge -p "$(cat <<EOF
status:
  conditions:
  - type: Accepted
    status: "True"
    reason: Accepted
    message: Rebooting the node
    lastTransitionTime: $(date -u +%FT%TZ)
  - type: Succeeded
    status: "True"
    reason: Rebooted
    message: The node rebooted
    lastTransitionTime: $(date -u +%FT%TZ)
EOF
)"
```

The remediation controller records the end of the remediation. Show the
remediation section of the `Incident`:

```bash
kubectl wait incident/accelerator-health-worker --for=condition=Remediated --timeout=1m
kubectl get incident accelerator-health-worker -o jsonpath='{.status.remediation}{"\n"}'
```

```json
{"action":"REBOOT","request":"accelerator-health-worker-a1","ruleSet":"gpu-nodes/post-reboot-validation","startTime":"2026-12-15T10:14:47Z","state":"Succeeded","target":{"kind":"Node","match":"accelerator-health-worker"}}
```

If the plugin does not accept the request, it sets `Accepted` to `False`. If the
action fails, the plugin sets `Succeeded` to `False`. If one of these occurs,
the remediation fails. The remediation controller does not try the next step of
the recovery ladder.

#### 5. Monitor the revalidation

After the repair, the remediation controller tests the node again. It creates
a ValidationRequest with the tests of the rule `post-reboot-validation`. The
ValidationRequest has the same name as the RemediationRequest. The lifecycle
controller runs the simulated `dcgm-diag-test` on the node.

Show the ValidationRequest:

```bash
kubectl get validationrequests
```

```text
NAME                           TRIGGER        PHASE     AGE
accelerator-health-worker-a1   Revalidation   Running   2s
```

While the test runs, the condition `Revalidated` of the `Incident` is `False`,
with the reason `InProgress`. After some seconds, the test passes. The
remediation controller records the result in the `Incident`:

```bash
kubectl wait incident/accelerator-health-worker --for=condition=Revalidated --timeout=3m
kubectl get incident accelerator-health-worker -o yaml
```

```yaml
status:
  conditions:
  - type: Quarantined
    status: "True"
    reason: Succeeded
    message: Quarantined by the rules gpu-nodes/fatal-failures
  - type: Drained
    status: "True"
    reason: Succeeded
    message: Drained the node with the rule set gpu-nodes/training
  - type: Remediated
    status: "True"
    reason: Succeeded
    message: Remediated with REBOOT by the RemediationRequest accelerator-health-worker-a1
  - type: Revalidated
    status: "True"
    reason: Succeeded
    message: The node passed dcgm-diag-test in the ValidationRequest accelerator-health-worker-a1
  drain:
    ruleSet: gpu-nodes/training
    startTime: "2026-12-15T10:13:36Z"
    state: Succeeded
  quarantine:
    cordoned: true
  remediation:
    action: REBOOT
    request: accelerator-health-worker-a1
    ruleSet: gpu-nodes/post-reboot-validation
    startTime: "2026-12-15T10:14:47Z"
    state: Succeeded
    target:
      kind: Node
      match: accelerator-health-worker
  revalidation:
    request: accelerator-health-worker-a1
    startTime: "2026-12-15T10:15:30Z"
    state: Succeeded
    tests:
    - dcgm-diag-test
```

Show the result of the test:

```bash
kubectl get validationrequest accelerator-health-worker-a1 -o jsonpath='{.status.results}{"\n"}'
```

```json
[{"message":"Simulated DCGM diagnostics passed","outcome":"Passed","target":"accelerator-health-worker","test":"dcgm-diag-test"}]
```

If the node fails the test, the condition `Revalidated` is `False`, with the
reason `Failed`. Its message gives the result of the test. If the rule of the
RemediationPolicy has no tests, the remediation controller creates no
ValidationRequest. Then the condition `Revalidated` is `True` immediately.

The node remains cordoned, because the failure is still open.

#### 6. Report the end of the failure

Report the end of the failure:

```bash
kubectl annotate node accelerator-health-worker --overwrite \
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"RESOLVED"}'
```

The router sets the status of the failure to `False`. Now no failure of the
node is open, and the node passed its test. For this reason, the quarantine
controller removes the quarantine: it uncordons the node.

```bash
kubectl wait incident/accelerator-health-worker --for=jsonpath='{.status.conditions[?(@.type=="Quarantined")].reason}'=Unquarantined --timeout=1m
kubectl get node accelerator-health-worker
kubectl get incident accelerator-health-worker -o jsonpath='{.status.conditions[?(@.type=="Quarantined")]}{"\n"}'
```

```text
NAME                        STATUS   ROLES    AGE   VERSION
accelerator-health-worker   Ready    <none>   31m   v1.37.0
{"lastTransitionTime":"2026-12-15T10:16:02Z","message":"The failures of the node are resolved, and its revalidation succeeded","observedGeneration":2,"reason":"Unquarantined","status":"False","type":"Quarantined"}
```

The `Incident` has no `quarantine` section after the release.

The new training pod starts on `accelerator-health-worker`, with the eight GPUs
of the node:

```bash
kubectl -n training-demo rollout status deployment/trainer
kubectl -n training-demo get pods -o wide
```

If the failure ends before the node passes its test, the quarantine stays.
Then the condition `Quarantined` is `False`, with the reason `Paused`. The
quarantine controller removes the quarantine after the node passes the test.
If the node fails the test, the quarantine stays. If the node had no repair,
the quarantine controller removes the quarantine when the failure ends.

The `Incident` stays after the release. No component deletes it yet.

Show the logs of the components:

```bash
kubectl -n kube-accelerator-health-operator logs deploy/router
kubectl -n kube-accelerator-health-operator logs deploy/quarantine
kubectl -n kube-accelerator-health-operator logs deploy/drainer
kubectl -n kube-accelerator-health-operator logs deploy/remediation
kubectl -n kube-accelerator-health-operator logs deploy/lifecycle
```

### Simulate a device failure

In this procedure, you simulate a failure of one GPU of the worker node
`accelerator-health-worker2`. One inference pod uses the GPU. The GPU must
reset, but the node does not have to reboot. These events occur:

1. The router writes the failure of the GPU to the `Incident` of the node.
2. The quarantine controller cordons the node, as for a node failure.
3. The drainer evicts only the inference pod that uses the GPU. The other
   inference pods continue to operate.
4. The remediation controller asks a remediation plugin to reset the GPU.
5. The remediation controller does not test the node after the reset.
6. You report the end of the failure. The quarantine controller uncordons the
   node, and the new inference pod starts.

#### 1. Find the GPU of an inference pod

Get the name of an inference pod, and the ID of its GPU. The ID comes from the
annotation `dgxc.nvidia.com/devices` of the pod:

```bash
POD=$(kubectl -n inference-demo get pods -o jsonpath='{.items[0].metadata.name}')
GPU=$(kubectl -n inference-demo get pod "$POD" -o jsonpath='{.metadata.annotations.dgxc\.nvidia\.com/devices}' | sed -E 's/.*\["([^"]+)"\].*/\1/')
echo "$POD uses $GPU"
```

```text
inference-server-665569d64b-9p487 uses gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4
```

If the output does not show a GPU, the pod device mapper did not write the
annotation yet. Wait some seconds, and do this step again.

#### 2. Send a fault

1. Open two more terminals.
2. In the first terminal, monitor the node:

   ```bash
   kubectl get node accelerator-health-worker2 -w
   ```

3. In the second terminal, monitor the pods of the inference workload:

   ```bash
   kubectl -n inference-demo get pods -o wide -w
   ```

4. In the terminal where you set `GPU`, add an incident annotation to the
   node:

   ```bash
   kubectl annotate node accelerator-health-worker2 --overwrite \
     health-check-client/incident='{"reason":"GpuDoubleBitEccError","status":"CRITICAL","impact":{"scope":"DEVICE","componentKind":"GPU","id":"'"$GPU"'","node":"accelerator-health-worker2"},"recoveryLadder":[{"scope":"DEVICE","suggestedAction":"COMPONENT_RESET"}]}'
   ```

The impact of this incident identifies the failed GPU:

- `scope` is `DEVICE`.
- `componentKind` is the kind of the device: `GPU`.
- `id` is the ID of the GPU. The pod device mapper uses the same ID.
- `node` is the name of the node that has the GPU.

The recovery ladder has one step: a reset of the GPU. The step has the scope
`DEVICE` and the action `COMPONENT_RESET`.

The Helm value `podDeviceMapper.partialRemediationEntityTypes` gives the kinds
of devices that the pod device mapper records. The `componentKind` of the
impact must be one of these kinds. If not, the drainer moves all of the pods of
the node.

#### 3. Monitor the quarantine

After some seconds, the status of the node changes to
`Ready,SchedulingDisabled`. A failure of a device quarantines the full node, as
a failure of a node does. These events occur:

- The router writes the incident to the `Incident` of the node, as an entry of
  the type `DeviceFailed`. The selector of the impact identifies the GPU. A
  `WARNING` incident gives an entry of the type `DeviceDegraded`.
- The rule `fatal-failures` of the QuarantinePolicy matches the entry. As a
  result, the quarantine controller cordons the node.
- The rule `gpu-fault-label` matches the impact on a GPU. As a result, the
  quarantine controller adds the label `nvidia.com/gpu-fault=active` to the
  node.

Show the `Incident`:

```bash
kubectl get incident accelerator-health-worker2 -o yaml
```

```yaml
spec:
  incidents:
  - impact:
    - reasons:
      - GpuDoubleBitEccError
      recoveryLadder:
      - action: COMPONENT_RESET
        scope: DEVICE
      selector:
        kind: GPU
        match: gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4
    message: health-check-client reported GpuDoubleBitEccError
    status: "True"
    type: DeviceFailed
status:
  conditions:
  - type: Quarantined
    status: "True"
    reason: Succeeded
    message: Quarantined by the rules gpu-nodes/fatal-failures, gpu-nodes/gpu-fault-label
  - type: Drained
    status: "False"
    reason: InProgress
    message: Draining the pods of GPU gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4 with the rule set gpu-nodes/inference
  drain:
    devices:
    - kind: GPU
      match: gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4
    ruleSet: gpu-nodes/inference
    startTime: "2026-12-15T16:25:17Z"
    state: Running
  quarantine:
    cordoned: true
    labels:
    - key: nvidia.com/gpu-fault
      order: 2
      priority: 10
      value: active
```

The `quarantine` section records the label. At the release, the quarantine
controller removes only the labels that it added.

The drain starts immediately after the quarantine. The rule `inference` of the
DrainPolicy controls the drain. The `devices` of the `drain` section show the
GPU: the drain is partial.

#### 4. Monitor the eviction

The drainer finds the pods that use the GPU in the annotation
`dgxc.nvidia.com/devices` of each pod. It evicts only these pods. In the second
terminal, you see these changes:

- The inference pod that uses the GPU changes to `Terminating`.
- A new inference pod is `Pending`. It cannot start, because the quarantine
  controller cordoned the node. The inference pods operate only on the nodes of
  the pool `inference`.

The other three inference pods continue to operate on the node.

If a pod uses GPUs that its annotation does not show, the drain waits. It
waits until the pod device mapper writes the GPUs of the pod.

Wait until the drainer records the end of the drain:

```bash
kubectl wait incident/accelerator-health-worker2 --for=condition=Drained --timeout=5m
kubectl get incident accelerator-health-worker2 -o jsonpath='{.status.drain}{"\n"}'
```

```json
{"devices":[{"kind":"GPU","match":"gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4"}],"ruleSet":"gpu-nodes/inference","startTime":"2026-12-15T16:25:17Z","state":"Succeeded"}
```

#### 5. Monitor the remediation

After the drain, the remediation controller selects the repair for the GPU:

1. It compares the failure and the node with the rules of the
   RemediationPolicy.
2. It uses the rule with the highest priority that matches. In this procedure,
   the rule is `default`. The rule `post-reboot-validation` does not match,
   because the recovery ladder has no reboot.
3. The controller creates a RemediationRequest for the first step of the
   recovery ladder: `COMPONENT_RESET` of the GPU.

Show the specification of the RemediationRequest after the remediation starts:

```bash
kubectl wait incident/accelerator-health-worker2 --for=jsonpath='{.status.remediation.state}'=Running --timeout=1m
kubectl get remediationrequest accelerator-health-worker2-a1 -o jsonpath='{.spec}{"\n"}'
```

```json
{"impactSelector":{"kind":"GPU","match":"gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4"},"parameters":{"force":"false"},"recoveryAction":"COMPONENT_RESET"}
```

The `impactSelector` of the request identifies the GPU. The remediation plugin
resets only this GPU. The `parameters` come from the rule `default`.

Do the work of the remediation plugin. Set the conditions of the request to
show that the plugin accepted the request, and that the reset is complete:

```bash
kubectl patch remediationrequest accelerator-health-worker2-a1 --subresource=status --type=merge -p "$(cat <<EOF
status:
  conditions:
  - type: Accepted
    status: "True"
    reason: Accepted
    message: Resetting the GPU
    lastTransitionTime: $(date -u +%FT%TZ)
  - type: Succeeded
    status: "True"
    reason: Reset
    message: The GPU reset
    lastTransitionTime: $(date -u +%FT%TZ)
EOF
)"
```

The remediation controller does not test the node after the repair of a
device. It creates no ValidationRequest, and it sets the condition
`Revalidated` to `True` immediately:

```bash
kubectl wait incident/accelerator-health-worker2 --for=condition=Revalidated --timeout=1m
kubectl get incident accelerator-health-worker2 -o yaml
```

```yaml
status:
  conditions:
  - type: Quarantined
    status: "True"
    reason: Succeeded
    message: Quarantined by the rules gpu-nodes/fatal-failures, gpu-nodes/gpu-fault-label
  - type: Drained
    status: "True"
    reason: Succeeded
    message: Drained the pods of GPU gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4 with the rule set gpu-nodes/inference
  - type: Remediated
    status: "True"
    reason: Succeeded
    message: Remediated with COMPONENT_RESET by the RemediationRequest accelerator-health-worker2-a1
  - type: Revalidated
    status: "True"
    reason: Succeeded
    message: The remediation of the device GPU gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4 needs no revalidation
  drain:
    devices:
    - kind: GPU
      match: gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4
    ruleSet: gpu-nodes/inference
    startTime: "2026-12-15T16:25:17Z"
    state: Succeeded
  quarantine:
    cordoned: true
    labels:
    - key: nvidia.com/gpu-fault
      order: 2
      priority: 10
      value: active
  remediation:
    action: COMPONENT_RESET
    request: accelerator-health-worker2-a1
    ruleSet: gpu-nodes/default
    startTime: "2026-12-15T16:26:27Z"
    state: Succeeded
    target:
      kind: GPU
      match: gpu-55ff64cb-4b9f-575e-cd22-29f3e9ddc8e4
  revalidation:
    state: Succeeded
```

The node remains cordoned, because the failure of the GPU is still open.

#### 6. Report the end of the failure

Report the end of the failure of the GPU. The incident must have the same
impact as the failure:

```bash
kubectl annotate node accelerator-health-worker2 --overwrite \
  health-check-client/incident='{"reason":"GpuDoubleBitEccError","status":"RESOLVED","impact":{"scope":"DEVICE","componentKind":"GPU","id":"'"$GPU"'","node":"accelerator-health-worker2"}}'
```

The router sets the status of the failure to `False`. Now no failure of the
node is open. For this reason, the quarantine controller removes the
quarantine: it uncordons the node, and it removes the label
`nvidia.com/gpu-fault`.

```bash
kubectl wait incident/accelerator-health-worker2 --for=jsonpath='{.status.conditions[?(@.type=="Quarantined")].reason}'=Unquarantined --timeout=1m
kubectl get node accelerator-health-worker2 -L nvidia.com/gpu-fault
kubectl get incident accelerator-health-worker2 -o jsonpath='{.status.conditions[?(@.type=="Quarantined")]}{"\n"}'
```

```text
NAME                         STATUS   ROLES    AGE   VERSION   GPU-FAULT
accelerator-health-worker2   Ready    <none>   36m   v1.37.0
{"lastTransitionTime":"2026-12-15T16:26:27Z","message":"The failures of the node are resolved, and its revalidation succeeded","observedGeneration":2,"reason":"Unquarantined","status":"False","type":"Quarantined"}
```

The new inference pod starts on `accelerator-health-worker2`:

```bash
kubectl -n inference-demo rollout status deployment/inference-server
kubectl -n inference-demo get pods -o wide
```

### Do the simulations again

To do the simulations again from step 2 of
[Prepare the simulations](#prepare-the-simulations), do these steps:

1. Remove the incident annotations from the nodes.
2. Delete the `Incident` of each node. This also deletes the
   RemediationRequests and the ValidationRequests of the `Incident`.
3. Uncordon the nodes, and remove the label `nvidia.com/gpu-fault`. This step
   is necessary only if you did not report the end of a failure.
4. Remove the nodes from their pools.
5. Delete the namespaces of the workloads.

```bash
kubectl annotate node accelerator-health-worker accelerator-health-worker2 health-check-client/incident-
kubectl delete incident accelerator-health-worker accelerator-health-worker2 --ignore-not-found
kubectl uncordon accelerator-health-worker accelerator-health-worker2
kubectl label node accelerator-health-worker accelerator-health-worker2 example.com/pool- nvidia.com/gpu-fault-
kubectl delete namespace training-demo inference-demo
```

### Test a node

In this procedure, the lifecycle controller runs a test on the node
`accelerator-health-worker2`. It runs the test as a Job on the node. Then it
records the result in a `ValidationRequest`.

#### 1. Create a test

Create the ValidationTest `node-smoke-test`. Its container writes a result to
its termination message, and the result has the metric `busbw_gbps`. The test
passes when the container exits with code 0 and the metric is 400 or more.

```bash
kubectl apply -f - <<'EOF'
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: node-smoke-test
spec:
  template:
    apiVersion: batch/v1
    kind: Job
    spec:
      template:
        spec:
          containers:
          - name: test
            image: busybox
            command:
            - sh
            - -c
            - echo '{"metrics":{"busbw_gbps":"412.5"},"message":"The test passed"}' > /dev/termination-log
  passIf: double(status.metrics.busbw_gbps) >= 400.0
  timeout: 5m
EOF
```

The lifecycle controller reads the ValidationTests only when it starts. Restart
the lifecycle controller, and wait until the new pod is ready:

```bash
kubectl -n kube-accelerator-health-operator rollout restart deployment/lifecycle
kubectl -n kube-accelerator-health-operator rollout status deployment/lifecycle
```

#### 2. Request the test

Create a `ValidationRequest` for the test on the node:

```bash
kubectl apply -f - <<'EOF'
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationRequest
metadata:
  name: worker2-smoke-test
spec:
  targets:
  - name: accelerator-health-worker2
  tests:
  - node-smoke-test
EOF
```

#### 3. Monitor the test

Monitor the phase of the request:

```bash
kubectl get validationrequest worker2-smoke-test --watch
```

After some seconds, the phase changes from `Running` to `Succeeded`:

```text
NAME                 TRIGGER    PHASE       AGE
worker2-smoke-test   OnDemand   Running     1s
worker2-smoke-test   OnDemand   Succeeded   5s
```

Show the status of the request:

```bash
kubectl get validationrequest worker2-smoke-test -o yaml
```

The status shows the attempt of the test, and the result:

```yaml
status:
  completionTime: "2026-12-15T13:24:09Z"
  phase: Succeeded
  results:
  - message: The test passed
    metrics:
      busbw_gbps: "412.5"
    outcome: Passed
    target: accelerator-health-worker2
    test: node-smoke-test
  startTime: "2026-12-15T13:24:05Z"
  testGroups:
  - attempts:
    - endTime: "2026-12-15T13:24:09Z"
      objectName: worker2-smoke-test-node-smoke-test-group-1-1
      phase: Succeeded
      startTime: "2026-12-15T13:24:05Z"
    name: node-smoke-test-group-1
    nodes:
    - accelerator-health-worker2
    phase: Succeeded
    target: accelerator-health-worker2
    tests:
    - node-smoke-test
```

The lifecycle controller deletes the Job of the attempt after it records the
result.

The exit code of the test container gives the outcome of the test. The code 0
gives `Passed`, 1 gives `Failed`, and 2 gives `Unknown`. Other codes give
`Failed`. If an attempt fails, the lifecycle controller tries again, as many
times as the `retries` of the test. An attempt that takes longer than the
`timeout` of the test fails with the reason `TestTimeout`.

#### Use a test runner

A test runner is a controller that runs tests from its own custom resource. An
example is NVCRE. The ValidationTest `nccl-all-reduce` in
[`validationtest.yaml`](examples/validationtest.yaml) uses NVCRE. The lifecycle
controller creates the custom resource in its namespace, with the names of the
nodes at `nodesPath`. Then it reads the outcome from the conditions of the
resource.

The lifecycle controller must have access to the custom resource. To give
access, create a ClusterRole with the label
`accelerator-health.node.x-k8s.io/aggregate-to-lifecycle: "true"`. The Helm
chart gives the rules of this ClusterRole to the lifecycle controller, in its
namespace only. This example gives access to the Certifications of NVCRE:

```bash
kubectl apply -f - <<'EOF'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: nvcre-test-runner
  labels:
    accelerator-health.node.x-k8s.io/aggregate-to-lifecycle: "true"
rules:
- apiGroups:
  - nvcre.nvidia.com
  resources:
  - certifications
  verbs:
  - get
  - list
  - watch
  - create
  - delete
EOF
```

#### Delete the test

Delete the request and the test:

```bash
kubectl delete validationrequest worker2-smoke-test
kubectl delete validationtest node-smoke-test
```

### Delete the environment

Delete the cluster and all of the components in it:

```bash
make dev-env-clean
```

This command does not delete the local image registry. Other ctlptl clusters
can use the registry.

### Make targets

| Target | What it does |
| --- | --- |
| `make dev-env` | Creates the cluster and starts Tilt. |
| `make dev-env-clean` | Deletes the cluster and all of the components that Tilt deployed. |
| `make cluster-create` | Creates the cluster and its image registry. Sets the kubectl context to the cluster. |
| `make cluster-delete` | Deletes the cluster. It does not delete the registry. |
| `make tilt-up` | Builds and deploys the components. Deploys them again after each change. |
| `make tilt-down` | Deletes the components that Tilt deployed. |
| `make tilt-ci` | Builds and deploys the components one time. Waits until all of the components are ready. |
| `make gen` | Generates the Go code for `proto/v1/incident.proto`, the deepcopy functions, and the CRDs. |
| `make deepcopy` | Generates the deepcopy functions of the API types in `apis/` with controller-gen. |
| `make crds` | Generates the CRDs of the API types in `apis/` into `deploy/kube-accelerator-health-operator/crds`. Helm installs these CRDs before the chart. |
