# kube-accelerator-health-operator

> [!CAUTION]
> Do not use this prototype in production. AI tools generated the code and the
> documentation of this prototype.

**A common health and remediation pipeline for accelerators in Kubernetes**

When a node or a GPU fails, the pipeline does these steps:

- **Quarantine**: it cordons the node.
- **Drain**: it evicts the pods of the node, or only the pods of the failed GPU.
- **Repair**: it asks a remediation plugin to reboot the node or to reset the
  GPU.
- **Release**: when the failure ends, it tests a node that it fully drained.
  Then it uncordons the node.

Each step records its progress in the `Incident` resource of the node. The
router writes the `Incident` from the reports of the health checks, and runs
two replicas. One replica deletes the `Incident` of a released, deleted or
replaced node, and each `Incident` after 14 days. That replica also writes each
type of failure of an `Incident` as a condition of the node, such as
`NodeFailed`.

## Demo

The demo runs in a [kind](https://kind.sigs.k8s.io/) cluster on your computer,
and it needs no GPUs. The
[example DRA driver](https://github.com/kubernetes-sigs/dra-example-driver) of
Kubernetes publishes eight simulated GPUs on each worker node. A health check
client on each worker node sends the incident in the node annotation
`health-check-client/incident` to the pipeline.

The demo has two flows:

| | Node failure | GPU failure |
| --- | --- | --- |
| Node | `accelerator-health-worker` | `accelerator-health-worker2` |
| Workload | Training: one pod with eight GPUs | Inference: four pods with one GPU each |
| Quarantine | Cordon the node | Cordon the node |
| Drain | Evict the training pod | Evict only the pod of the failed GPU |
| Repair | Reboot the node | Reset the GPU |
| Test after the failure ends | The simulated `dcgm-diag-test` | No test |

The demo has no remediation plugin. You do the work of the plugin with
`kubectl patch`.

### Prerequisites

Install [Docker](https://docs.docker.com/get-docker/),
[kind](https://kind.sigs.k8s.io/), [ctlptl](https://github.com/tilt-dev/ctlptl),
[Tilt](https://tilt.dev/), [Helm](https://helm.sh/), and
[kubectl](https://kubernetes.io/docs/tasks/tools/).

### 1. Start the environment

```bash
make dev-env  # Create the cluster kind-accelerator-health, set the kubectl context to it, and start Tilt
```

Tilt deploys the pipeline, the health check clients, the example DRA driver,
and the pod device mapper of [NVSentinel](https://github.com/NVIDIA/NVSentinel).
Wait until all of the resources are ready in the Tilt UI at
<http://localhost:10350>.

### 2. Prepare the demo

```bash
# Apply the policy and the simulated test. The controllers read them only when they start.
kubectl apply -f examples/pipelinepolicy.yaml -f examples/validationtest-simulated.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/quarantine deployment/drainer deployment/remediation deployment/revalidation deployment/lifecycle
kubectl -n kube-accelerator-health-operator rollout status deployment/quarantine deployment/drainer deployment/remediation deployment/revalidation deployment/lifecycle

# Put each worker node in a pool, and start the workloads
kubectl label node accelerator-health-worker example.com/pool=training
kubectl label node accelerator-health-worker2 example.com/pool=inference
kubectl apply -f examples/training-workload.yaml -f examples/inference-workload.yaml
kubectl -n training-demo rollout status deployment/trainer
kubectl -n inference-demo rollout status deployment/inference-server
```

To monitor the demo, run these commands in two more terminals:

```bash
kubectl get nodes -w
kubectl get pods -A -l 'app in (trainer,inference-server)' -o wide -w
```

### 3. Simulate a node failure

```bash
# Report a critical failure of the node. Its recovery ladder has one step: a reboot of the node.
kubectl annotate node accelerator-health-worker --overwrite \
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"CRITICAL","recoveryLadder":[{"scope":"NODE","suggestedAction":"REBOOT"}]}'

# The pipeline cordons the node and evicts the training pod. Wait until it asks for the reboot.
kubectl wait --for=create remediationrequest/accelerator-health-worker-a1 --timeout=5m
kubectl get remediationrequest accelerator-health-worker-a1
```

```text
NAME                           ENTITY                      ACTION   ACCEPTED   SUCCEEDED   AGE
accelerator-health-worker-a1   accelerator-health-worker   REBOOT                          0s
```

The new training pod waits, because no other node has eight free GPUs.

```bash
# Do the work of the remediation plugin: accept the request, and report the end of the reboot
kubectl patch remediationrequest accelerator-health-worker-a1 --subresource=status --type=merge -p "
status:
  conditions:
  - {type: Accepted, status: 'True', reason: Accepted, message: Rebooting the node, lastTransitionTime: $(date -u +%FT%TZ)}
  - {type: Succeeded, status: 'True', reason: Rebooted, message: The node rebooted, lastTransitionTime: $(date -u +%FT%TZ)}"

# Report the end of the failure. The pipeline tests the node with the simulated dcgm-diag-test.
kubectl annotate node accelerator-health-worker --overwrite \
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"RESOLVED"}'
kubectl wait incident/accelerator-health-worker --for=condition=Revalidated --timeout=3m

# The node passed the test. The pipeline uncordons the node, and the training pod starts again. Then the router deletes the Incident.
kubectl -n training-demo rollout status deployment/trainer
kubectl get incidents
```

```text
No resources found
```

### 4. Simulate a GPU failure

```bash
# Get the GPU of an inference pod. The pod device mapper writes the GPUs of each pod to its annotation dgxc.nvidia.com/devices.
POD=$(kubectl -n inference-demo get pods -o jsonpath='{.items[0].metadata.name}')
GPU=$(kubectl -n inference-demo get pod "$POD" -o jsonpath='{.metadata.annotations.dgxc\.nvidia\.com/devices}' | sed -E 's/.*\["([^"]+)"\].*/\1/')
echo "$POD uses $GPU"
```

```text
inference-server-665569d64b-c5jvl uses gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71
```

```bash
# Report a critical failure of the GPU. The impact identifies the GPU and its node. The recovery ladder has one step: a reset of the GPU.
IMPACT='{"scope":"DEVICE","componentKind":"GPU","id":"'"$GPU"'","node":"accelerator-health-worker2"}'
kubectl annotate node accelerator-health-worker2 --overwrite \
  health-check-client/incident='{"reason":"GpuDoubleBitEccError","status":"CRITICAL","impact":'"$IMPACT"',"recoveryLadder":[{"scope":"DEVICE","suggestedAction":"COMPONENT_RESET"}]}'

# The pipeline cordons the node, and evicts only the pod of the GPU. Wait until it asks for the reset.
kubectl wait --for=create remediationrequest/accelerator-health-worker2-a1 --timeout=5m
kubectl -n inference-demo get pods
kubectl get remediationrequest accelerator-health-worker2-a1
```

```text
NAME                                READY   STATUS    RESTARTS   AGE
inference-server-665569d64b-k9mj4   1/1     Running   0          2m40s
inference-server-665569d64b-lhrrb   0/1     Pending   0          70s
inference-server-665569d64b-q6jzq   1/1     Running   0          2m40s
inference-server-665569d64b-z26qq   1/1     Running   0          2m40s
NAME                            ENTITY                                     ACTION            ACCEPTED   SUCCEEDED   AGE
accelerator-health-worker2-a1   gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71   COMPONENT_RESET                          0s
```

The other three inference pods continue to operate. The new inference pod
waits, because the pipeline cordoned the node.

```bash
# Do the work of the remediation plugin: accept the request, and report the end of the reset
kubectl patch remediationrequest accelerator-health-worker2-a1 --subresource=status --type=merge -p "
status:
  conditions:
  - {type: Accepted, status: 'True', reason: Accepted, message: Resetting the GPU, lastTransitionTime: $(date -u +%FT%TZ)}
  - {type: Succeeded, status: 'True', reason: Reset, message: The GPU reset, lastTransitionTime: $(date -u +%FT%TZ)}"

# Report the end of the failure, with the same impact. The rule of the pool inference turns off the test, so the pipeline uncordons the node. Then the router deletes the Incident.
kubectl annotate node accelerator-health-worker2 --overwrite \
  health-check-client/incident='{"reason":"GpuDoubleBitEccError","status":"RESOLVED","impact":'"$IMPACT"'}'
kubectl -n inference-demo rollout status deployment/inference-server
kubectl get incidents
```

```text
No resources found
```

### 5. Check the history

```bash
# The router deleted the Incidents, but the apiserver keeps the history of both failures: each report of a failure and of its end.
kubectl get incidentreports
```

```text
NAME      NODE                         AGENT                 REASON                 STATUS     AGE
26928c4   accelerator-health-worker    health-check-client   DeviceFellOffBus       CRITICAL   9m
9548a1e   accelerator-health-worker    health-check-client   DeviceFellOffBus       RESOLVED   7m
9eda296   accelerator-health-worker2   health-check-client   GpuDoubleBitEccError   RESOLVED   1m
eb38c58   accelerator-health-worker2   health-check-client   GpuDoubleBitEccError   CRITICAL   3m
```

The name of a report is a short hash of its body. A report that a health check sends again has the same name, so the apiserver keeps it once.

### 6. Clean up

```bash
# Reset the demo. The deletion of an Incident ends the quarantine of its node, and deletes the requests of the Incident. Then you can do it again from step 2.
kubectl annotate node accelerator-health-worker accelerator-health-worker2 health-check-client/incident-
kubectl delete incident accelerator-health-worker accelerator-health-worker2 --ignore-not-found
kubectl label node accelerator-health-worker accelerator-health-worker2 example.com/pool-
kubectl delete namespace training-demo inference-demo

# Or delete the environment
make dev-env-clean
```

## Learn more

- [`apis/v1alpha1`](apis/v1alpha1) has the custom resources, such as `Incident`
  and the policies. The `PipelinePolicy` tells each step what to do.
  [`examples`](examples) has an example of each resource.
- [`proto/v1/incident.proto`](proto/v1/incident.proto) has the gRPC API that
  health checks use to report incidents.
- [`apis/apiserver/v1alpha1`](apis/apiserver/v1alpha1) has the `IncidentReport`
  API for the history of the incidents. The apiserver serves it as an aggregated
  API, so `kubectl get incidentreports` works. It keeps the reports in memory.
  The name of a report is a short hash of its spec, so a heartbeat writes
  nothing. The router sends each incident that it accepts to the apiserver, best
  effort. With `apiserver.incidents.enabled=true` (off by default), the
  apiserver also serves the Incidents from memory, and the router and the
  stages use them there: a first step to one front door for the data.
- The [`Makefile`](Makefile) has the targets of the development environment.
