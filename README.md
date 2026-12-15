# kube-accelerator-health-operator

Kubernetes Operator for managing accelerator health.

The router is the entry point of the accelerator health pipeline: knowledge
plugins report incidents to it over gRPC, with the `IncidentServiceV1` API of
[`proto/v1/incident.proto`](proto/v1/incident.proto). It writes the incidents of
each node to the `Incident` of the node: a cluster-scoped
`accelerator-health.node.x-k8s.io/v1alpha1` resource, defined in
[`apis/v1alpha1`](apis/v1alpha1), and named after the node.

This prototype supports only node faults. The `impact` of an incident has the
`componentKind` `node`, and its identifier (`name`, `id` or `label`) is the node
name. The router rejects a batch with any other impact with `InvalidArgument`.

## API

The custom resources of the pipeline are in [`apis/v1alpha1`](apis/v1alpha1),
in the group `accelerator-health.node.x-k8s.io`. [`examples`](examples) has an
example of each:

| Kind | Example | What it is |
| --- | --- | --- |
| `Incident` | [`incident.yaml`](examples/incident.yaml) | The open failures of a node, which the router writes |
| `QuarantinePolicy` | [`quarantinepolicy.yaml`](examples/quarantinepolicy.yaml) | How a failed node is kept from new workloads, and the circuit breakers that limit the quarantines |
| `DrainPolicy` | [`drainpolicy.yaml`](examples/drainpolicy.yaml) | How the workloads leave a quarantined node |
| `DrainRequest` | [`drainrequest.yaml`](examples/drainrequest.yaml) | The drain of a node by a drain plugin, such as the Slinky drainer |
| `RemediationPolicy` | [`remediationpolicy.yaml`](examples/remediationpolicy.yaml) | Which nodes are remediated, and the tests that they pass before they return to service |

The policy examples are the default configuration of NVSentinel. The quarantine
controller reads the QuarantinePolicies, and the drainer the DrainPolicies. No
controller reads the RemediationPolicies yet.

## Development environment

The development environment is a [kind](https://kind.sigs.k8s.io/) cluster
with one control plane node and two worker nodes.
[Tilt](https://tilt.dev/) builds the images and deploys:

- the router, the quarantine controller, the drainer and the remediation
  controller, on the control plane node, with the Helm chart in
  [`deploy/kube-accelerator-health-operator`](deploy/kube-accelerator-health-operator).
  The quarantine controller quarantines the node of an Incident as the
  QuarantinePolicies say, and the drainer drains it as the DrainPolicies say.
  The remediation controller reconciles the Incidents, and only logs them for
  now;
- a health check client, on each worker node, from
  [`test/health-check-client`](test/health-check-client). It reports the
  incident in an annotation of its node to the router.

### Prerequisites

[Docker](https://docs.docker.com/get-docker/),
[kind](https://kind.sigs.k8s.io/), [ctlptl](https://github.com/tilt-dev/ctlptl),
[Tilt](https://tilt.dev/), [Helm](https://helm.sh/) and
[kubectl](https://kubernetes.io/docs/tasks/tools/).

### Bring it up

```bash
make dev-env
```

This creates the cluster `kind-accelerator-health` with a local registry,
switches the kubectl context to it, and starts Tilt. The Tilt UI is at
<http://localhost:10350>, and the gRPC API of the router is forwarded to
`localhost:50051`. Tilt rebuilds and redeploys on every change.

Tilt deploys only to `kind-accelerator-health`, whatever kubectl context is
current.

### Walk through a node failure

This walk-through fails the worker node `accelerator-health-worker`, which runs
a workload. The router writes the failure to the Incident of the node, the
quarantine controller cordons the node, and the drainer evicts the workload,
which its Deployment starts again on `accelerator-health-worker2`.

#### 1. Apply the policies

The quarantine controller and the drainer read their policies when they start,
as NVSentinel reads its configuration. Apply the example policies, restart the
controllers, and wait for the new pods:

```bash
kubectl apply -f examples/quarantinepolicy.yaml -f examples/drainpolicy.yaml -f examples/remediationpolicy.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/quarantine deployment/drainer
kubectl -n kube-accelerator-health-operator rollout status deployment/quarantine deployment/drainer
```

Wait for the rollout before you send the fault: a drainer that started before
the DrainPolicy stops the drain of every node. A controller does not start when
a rule of its policies does not compile, or uses what it does not support yet:
the drain modes `EvictionRequest` and `External`, and `podScope: DevicePods`.
Its log names the policy and the rule. No controller reads the
RemediationPolicy yet.

#### 2. Create a workload

Each rule of the DrainPolicy selects a pool of nodes, and drains it with its own
pod policies. The rule `training` evicts at once the pods of the namespaces
`training-*` with the label `example.com/drain-mode: immediate`. On the other
nodes, the rule `default` waits for the pods to finish, as NVSentinel does by
default. Put the node in the pool `training`, and run a workload there that
sleeps:

```bash
kubectl label node accelerator-health-worker example.com/pool=training
kubectl apply -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: training-demo
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sleep
  namespace: training-demo
spec:
  selector:
    matchLabels:
      app: sleep
  template:
    metadata:
      labels:
        app: sleep
        example.com/drain-mode: immediate
    spec:
      affinity:
        nodeAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
          - weight: 100
            preference:
              matchExpressions:
              - key: example.com/pool
                operator: In
                values: [training]
      containers:
      - name: sleep
        image: busybox
        command: [sleep, infinity]
EOF
kubectl -n training-demo rollout status deployment/sleep
```

The pod of the workload prefers the nodes of the pool `training`, so it runs on
`accelerator-health-worker`.

#### 3. Send a fault

Watch the node, and the pods of the workload, each in a terminal of its own:

```bash
kubectl get node accelerator-health-worker -w
```

```bash
kubectl -n training-demo get pods -o wide -w
```

Then annotate the node with an incident, as the JSON of an `Incident` of the
`IncidentServiceV1` API. The health check client on the node reports it to the
router each time the annotation changes. This incident is critical, and
suggests a reboot of the node as its remediation:

```bash
kubectl annotate node accelerator-health-worker --overwrite \
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"CRITICAL","recoveryLadder":[{"scope":"NODE","suggestedAction":"REBOOT"}]}'
```

An incident without an `agent` is reported with the agent
`health-check-client`, and an incident without an `impact` as a fault of its
node: `{"scope":"NODE","componentKind":"node","name":"<node>"}`.

#### 4. Watch the quarantine

Within seconds, the node is `Ready,SchedulingDisabled`. The router wrote the
incident to the Incident of the node as a `NodeFailed` entry, which lists the
reasons of the open faults; a `WARNING` incident would be a `NodeDegraded`
entry. The rule `fatal-failures` of the QuarantinePolicy matches the entry, so
the quarantine controller cordoned the node, and recorded the quarantine in the
status of the Incident:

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
    message: Draining with the rule set gpu-nodes/training
  drain:
    ruleSet: gpu-nodes/training
    startTime: "2026-12-15T10:13:36Z"
    state: Running
  quarantine:
    cordoned: true
```

The drain started with the quarantine. The rule `training` decided it, once:
it has the highest priority of the rules of the DrainPolicy that match the node.

#### 5. Watch the eviction

The drainer evicted the pod of the workload at once: its watch shows it
`Terminating`, and a new pod of the Deployment `Running` on
`accelerator-health-worker2`. `sleep` does not stop on the SIGTERM of the
eviction, so the pod stops at the end of its grace period, 30 seconds later.
The drainer then records the end of the drain, about a minute after the fault:

```bash
kubectl wait incident/accelerator-health-worker --for=condition=Drained --timeout=5m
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
    message: Drained with the rule set gpu-nodes/training
  drain:
    ruleSet: gpu-nodes/training
    startTime: "2026-12-15T10:13:36Z"
    state: Succeeded
  quarantine:
    cordoned: true
```

The node stays cordoned: the controllers do not lift a quarantine yet. The logs
of the router, the quarantine controller, the drainer, and the remediation
controller, which only logs each change of the Incident for now:

```bash
kubectl -n kube-accelerator-health-operator logs deploy/router
kubectl -n kube-accelerator-health-operator logs deploy/quarantine
kubectl -n kube-accelerator-health-operator logs deploy/drainer
kubectl -n kube-accelerator-health-operator logs deploy/remediation
```

#### Start over

To walk through it again from step 2, remove the annotation and the Incident,
uncordon the node, and remove the workload:

```bash
kubectl annotate node accelerator-health-worker health-check-client/incident-
kubectl delete incident accelerator-health-worker
kubectl uncordon accelerator-health-worker
kubectl label node accelerator-health-worker example.com/pool-
kubectl delete namespace training-demo
```

### Tear it down

```bash
make dev-env-clean
```

This deletes the cluster with everything in it. The registry stays, so that
other ctlptl clusters can share it.

### Make targets

| Target | What it does |
| --- | --- |
| `make dev-env` | Create the cluster and start Tilt |
| `make dev-env-clean` | Delete the cluster, with everything that Tilt deployed in it |
| `make cluster-create` | Create the cluster and its registry, and switch the kubectl context to the cluster |
| `make cluster-delete` | Delete the cluster. The registry stays |
| `make tilt-up` | Build and deploy, then redeploy on every change |
| `make tilt-down` | Delete what Tilt deployed |
| `make tilt-ci` | Build and deploy once, and wait until everything is ready |
| `make gen` | Generate the Go code of `proto/v1/incident.proto`, and the deepcopy functions and the CRDs of the API types |
| `make deepcopy` | Generate the deepcopy functions of the API types in `apis/` with controller-gen |
| `make crds` | Generate the CRDs of the API types in `apis/` into `deploy/kube-accelerator-health-operator/crds`, which Helm installs before the chart |
