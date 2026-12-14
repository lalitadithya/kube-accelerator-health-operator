# kube-accelerator-health-operator

Kubernetes Operator for managing accelerator health.

The router is the entry point of the accelerator health pipeline: knowledge
plugins report incidents to it over gRPC, with the `IncidentServiceV1` API of
[`proto/v1/incident.proto`](proto/v1/incident.proto). This prototype writes
each batch of incidents that it receives to stdout.

## Development environment

The development environment is a [kind](https://kind.sigs.k8s.io/) cluster
with one control plane node and two worker nodes.
[Tilt](https://tilt.dev/) builds the images and deploys:

- the router, on the control plane node, with the Helm chart in
  [`deploy/kube-accelerator-health-operator`](deploy/kube-accelerator-health-operator);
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
incident without an `impact` as an incident of the whole node.

The router writes each batch that it receives to its stdout:

```bash
kubectl -n kube-accelerator-health-operator logs deploy/router -f
```

```json
{
  "version": 1,
  "incidents": [
    {
      "impact": {
        "scope": "NODE",
        "componentKind": "",
        "name": "accelerator-health-worker"
      },
      "agent": "health-check-client",
      "reason": "DeviceFellOffBus",
      "status": "CRITICAL",
      "recoveryLadder": [
        {
          "scope": "NODE",
          "suggestedAction": "REBOOT"
        }
      ],
      "measurements": {},
      "validationTests": []
    }
  ]
}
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
