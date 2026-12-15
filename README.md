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

The policy examples are the default configuration of NVSentinel. No controller
reads the policies yet.

## Development environment

The development environment is a [kind](https://kind.sigs.k8s.io/) cluster
with one control plane node and two worker nodes.
[Tilt](https://tilt.dev/) builds the images and deploys:

- the router, the quarantine controller and the drainer, on the control plane
  node, with the Helm chart in
  [`deploy/kube-accelerator-health-operator`](deploy/kube-accelerator-health-operator).
  The quarantine controller quarantines the node of an Incident as the
  QuarantinePolicies say, and the drainer drains it as the DrainPolicies say;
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

### Report an incident

Annotate a worker node with an incident, as the JSON of an `Incident`. The
health check client on that node reports it to the router. This incident is
critical, and suggests a reboot of the node as its remediation:

```bash
kubectl annotate node accelerator-health-worker --overwrite \
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"CRITICAL","recoveryLadder":[{"scope":"NODE","suggestedAction":"REBOOT"}]}'
```

The client reports the annotation each time its value changes. An incident
without an `agent` is reported with the agent `health-check-client`, and an
incident without an `impact` as a fault of its node:
`{"scope":"NODE","componentKind":"node","name":"<node>"}`.

The router writes it to the `Incident` of the node:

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
```

A `CRITICAL` incident is a `NodeFailed` entry, and a `WARNING` incident a
`NodeDegraded` entry. Each entry lists the reasons of the open faults. Resolve
the fault with the same reason:

```bash
kubectl annotate node accelerator-health-worker --overwrite \
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"RESOLVED"}'
```

The entry stays, with the status `False`:

```yaml
spec:
  incidents:
  - message: Resolved
    status: "False"
    type: NodeFailed
```

A `RESOLVED` incident without a reason resolves every fault of the node. The
router does not delete Incidents yet. It logs each Incident that it writes:

```bash
kubectl -n kube-accelerator-health-operator logs deploy/router -f
```

### Quarantine the node

The quarantine controller quarantines the node of an open failure when a rule
of a QuarantinePolicy matches it. It reads the QuarantinePolicies when it
starts, as NVSentinel reads its configuration, so restart it after a change.
Apply the example policy, which holds the default rules of NVSentinel, restart
the controller, then report the incident again:

```bash
kubectl apply -f examples/quarantinepolicy.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/quarantine
```

The controller does not start when a rule of a policy does not compile. Its
log names the policy and the rule.

The rule `fatal-failures` cordons the node. The controller records in the
status of the Incident what it applied, and reports the quarantine in the
condition `Quarantined`:

```bash
kubectl get node accelerator-health-worker
kubectl get incident accelerator-health-worker -o jsonpath='{.status}'
```

```yaml
conditions:
- type: Quarantined
  status: "True"
  reason: Succeeded
  message: Quarantined by the rules gpu-nodes/fatal-failures
quarantine:
  cordoned: true
```

A later failure only adds to the quarantine. A cordon or a taint that the node
had before is recorded as pre-existing, so that the end of the quarantine keeps
it. The controller does not lift a quarantine yet: uncordon the node by hand.
Its logs:

```bash
kubectl -n kube-accelerator-health-operator logs deploy/quarantine -f
```

### Drain the node

The drainer drains a quarantined node when a rule of a DrainPolicy matches the
node. It reads the DrainPolicies when it starts, so restart it after a change:

```bash
kubectl apply -f examples/drainpolicy.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/drainer
```

The rule with the highest priority that matches the node decides, once, when
the drain starts. Its pod policies give each pod a mode: `Evict` evicts it,
`DeleteAfterTimeout` waits for it and deletes it at the timeout, which counts
from the start of the drain, `WaitForCompletion` waits for it, and `Skip`
leaves it. A rule with no pod policy, or no rule, stops the drain: the node
stays quarantined. The drainer records the drain in the status of the
Incident, and reports it in the condition `Drained`:

```bash
kubectl get incident accelerator-health-worker -o jsonpath='{.status.drain}'
```

The drainer does not support the modes `EvictionRequest` and `External`, nor
`podScope: DevicePods`, yet, and does not start with them. Its logs:

```bash
kubectl -n kube-accelerator-health-operator logs deploy/drainer -f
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
