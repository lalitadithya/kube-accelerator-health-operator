# kube-accelerator-health-operator

> [!CAUTION]
> Do not use this prototype in production. AI tools generated the code and the
> documentation of this prototype.

**A common health and remediation pipeline for accelerators in Kubernetes**

When a node or a GPU fails, the pipeline does these steps:

- **Quarantine**: it cordons the node.
- **Drain**: it evicts the pods of the node, or only the pods of the failed GPU.
- **Log collection**: it collects the logs of the node in a pod, when the rule
  turns the log collection on.
- **Remediation**: it asks a remediation plugin to reboot the node or to reset
  the GPU. Then it waits for the end of the failure, for not more than the
  cool-down (10 minutes by default). After the end of the failure, it runs
  the tests of its rule, and the tests that the agent named. It also tests the
  node after the reset of a GPU. The condition `Remediated` is `True` when the
  tests pass, or when the rule and the agent name no test.
- **Release**: it uncordons the node after `Remediated` is `True`. When the
  remediation fails, the node stays cordoned. When the failure ends before the
  remediation starts, it uncordons the node with no test.

Each step records its progress in the `Incident` resource of the node. When
the policy turns a step off, the pipeline stops at that step. The log
collection is an exception: when it is off, the remediation starts after the
drain.

The apiserver writes the `Incident` from the reports of the health checks. A
user sets `spec.responsePaused` of an `Incident` to `true` to pause the
quarantine, the drain, the log collection and the remediation of its node. A
pause is not a cancel: a plugin can still run an open `RemediationRequest`.
Before maintenance, check the open requests with the owner of the plugin. A
database mode, or the webhook of the CRD mode, lets a user change only
`spec.responsePaused`. With the webhook off, the default, a user who can patch
an `Incident` can change all of its spec.

The incident controller deletes the `Incident` of a released node. It also
deletes each `Incident` with no activity for 14 days, but not a paused
`Incident`. The node owns its `Incident`, so the garbage collector deletes the
`Incident` of a deleted or replaced node. The deletion of an `Incident` leaves
the quarantine of its node. The incident controller can also write each type
of failure of an `Incident` as a Node condition, such as `NodeFailed`. A flag
turns this on.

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
| Remediation | Reboot the node | Reset the GPU |
| Test after the failure ends | The simulated `dcgm-diag-test` | No test |
| Release | Uncordon the node after the test | Uncordon the node |

The demo has no remediation plugin. You do the work of the plugin with
`kubectl patch`.

### Prerequisites

Install [Docker](https://docs.docker.com/get-docker/),
[kind](https://kind.sigs.k8s.io/), [ctlptl](https://github.com/tilt-dev/ctlptl),
[Tilt](https://tilt.dev/), [Helm](https://helm.sh/),
[kubectl](https://kubernetes.io/docs/tasks/tools/), and
[OpenSSL](https://www.openssl.org/), which makes the certificate of the apiserver.

### 1. Start the environment

```bash
make dev-env  # Create the cluster kind-accelerator-health, set the kubectl context to it, and start Tilt
```

Tilt deploys the pipeline with its node-agent, the health check clients and the
example DRA driver. Wait until all of the resources are ready in the Tilt UI at
<http://localhost:10350>.

### 2. Prepare the demo

```bash
# Apply the policy and the simulated test. The apiserver and the controllers read them only when they start.
# The test is a key of the ConfigMap validation-tests, which the development environment lists in validationTests.configMaps.
kubectl apply -f examples/pipelinepolicy.yaml -f examples/validationtest-simulated.yaml
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
kubectl -n kube-accelerator-health-operator rollout status deployment/apiserver deployment/controller-manager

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
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"CRITICAL","remediationLadder":[{"scope":"NODE","suggestedAction":"REBOOT"}]}'

# The pipeline cordons the node, evicts the training pod, and collects the logs of the node in a pod. Wait until it asks for the reboot.
# The name of a request has a hash of the node and the entity that its step acts on, the action, and the occurrence: 1 for a first failure.
REBOOT=$(printf '%s' accelerator-health-worker/Node/accelerator-health-worker | openssl dgst -sha256 -r | cut -c1-16)-reboot-1
kubectl wait --for=create remediationrequest/$REBOOT --timeout=5m
kubectl get node accelerator-health-worker
kubectl -n kube-accelerator-health-operator logs -l accelerator-health.node.x-k8s.io/log-collector
kubectl get remediationrequest $REBOOT
```

```text
NAME                        ENTITY                      ACTION   ACCEPTED   SUCCEEDED   COOLOFF   AGE
7479d8cd29c5ce58-reboot-1   accelerator-health-worker   REBOOT                                    0s
```

The new training pod waits, because no other node has eight free GPUs.

```bash
# Do the work of the remediation plugin: accept the request, and report the end of the reboot
kubectl patch remediationrequest $REBOOT --subresource=status --type=merge -p "
status:
  conditions:
  - {type: Accepted, status: 'True', reason: Accepted, message: Rebooting the node, lastTransitionTime: $(date -u +%FT%TZ)}
  - {type: Succeeded, status: 'True', reason: Rebooted, message: The node rebooted, lastTransitionTime: $(date -u +%FT%TZ)}"

# After the reboot, the pipeline waits for the end of the failure for not more than the cool-down of 10 minutes
kubectl wait incident/accelerator-health-worker --timeout=1m \
  --for=jsonpath='{.status.conditions[?(@.type=="Remediated")].message}'="CoolOff: waiting up to 10m0s for the impacts of Node accelerator-health-worker to resolve after the RemediationRequest $REBOOT"
```

Report the end of the failure before the end of the cool-down. When the
cool-down ends first, the remediation fails, and the node stays cordoned.

```bash
# Report the end of the failure. The pipeline tests the node with the simulated dcgm-diag-test in a ValidationRequest.
kubectl annotate node accelerator-health-worker --overwrite \
  health-check-client/incident='{"reason":"DeviceFellOffBus","status":"RESOLVED"}'

# The node passes the test, so Remediated becomes True. The pipeline uncordons the node, and the incident controller deletes the Incident.
kubectl wait incident/accelerator-health-worker --for=delete --timeout=5m

# The training pod starts again on the node
kubectl -n training-demo rollout status deployment/trainer
```

### 4. Simulate a GPU failure

```bash
# Get the GPU of an inference pod. The node-agent writes the GPUs of each pod to its annotation accelerator-health.node.x-k8s.io/devices.
POD=$(kubectl -n inference-demo get pods -o jsonpath='{.items[0].metadata.name}')
GPU=$(kubectl -n inference-demo get pod "$POD" -o jsonpath='{.metadata.annotations.accelerator-health\.node\.x-k8s\.io/devices}' | sed -E 's/.*\["([^"]+)"\].*/\1/')
echo "$POD uses $GPU"
```

```text
inference-server-665569d64b-c5jvl uses gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71
```

```bash
# Report a critical failure of the GPU. The impact identifies the GPU, and the token of the health check gives its node. The remediation ladder has one step: a reset of the GPU.
IMPACT='{"scope":"DEVICE","componentKind":"gpu","id":"'"$GPU"'"}'
kubectl annotate node accelerator-health-worker2 --overwrite \
  health-check-client/incident='{"reason":"GpuDoubleBitEccError","status":"CRITICAL","impact":['"$IMPACT"'],"remediationLadder":[{"scope":"DEVICE","suggestedAction":"COMPONENT_RESET"}]}'

# The pipeline cordons the node, and evicts only the pod of the GPU. Wait until it asks for the reset.
# The reset acts on the GPU, so the hash in the name of the request comes from the node and the GPU.
RESET=$(printf '%s' "accelerator-health-worker2/gpu/$GPU" | openssl dgst -sha256 -r | cut -c1-16)-component-reset-1
kubectl wait --for=create remediationrequest/$RESET --timeout=5m
kubectl -n inference-demo get pods
kubectl get remediationrequest $RESET
```

```text
NAME                                READY   STATUS    RESTARTS   AGE
inference-server-665569d64b-k9mj4   1/1     Running   0          2m40s
inference-server-665569d64b-lhrrb   0/1     Pending   0          70s
inference-server-665569d64b-q6jzq   1/1     Running   0          2m40s
inference-server-665569d64b-z26qq   1/1     Running   0          2m40s
NAME                                 ENTITY                                     ACTION            ACCEPTED   SUCCEEDED   COOLOFF   AGE
393057c741d38af9-component-reset-1   gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71   COMPONENT_RESET                                    0s
```

The other three inference pods continue to operate. The new inference pod
waits, because the pipeline cordoned the node.

```bash
# Do the work of the remediation plugin: accept the request, and report the end of the reset
kubectl patch remediationrequest $RESET --subresource=status --type=merge -p "
status:
  conditions:
  - {type: Accepted, status: 'True', reason: Accepted, message: Resetting the GPU, lastTransitionTime: $(date -u +%FT%TZ)}
  - {type: Succeeded, status: 'True', reason: Reset, message: The GPU reset, lastTransitionTime: $(date -u +%FT%TZ)}"

# After the reset, the pipeline waits for the end of the failure for not more than the cool-down of 10 minutes
kubectl wait incident/accelerator-health-worker2 --timeout=1m \
  --for=jsonpath='{.status.conditions[?(@.type=="Remediated")].message}'="CoolOff: waiting up to 10m0s for the impacts of gpu $GPU to resolve after the RemediationRequest $RESET"

# Report the end of the failure, with the same impact. The rule of the pool inference names no test, so Remediated becomes True at once.
# The pipeline uncordons the node, and the incident controller deletes the Incident.
kubectl annotate node accelerator-health-worker2 --overwrite \
  health-check-client/incident='{"reason":"GpuDoubleBitEccError","status":"RESOLVED","impact":['"$IMPACT"']}'
kubectl wait incident/accelerator-health-worker2 --for=delete --timeout=3m

# The new inference pod starts on the node
kubectl -n inference-demo rollout status deployment/inference-server
```

### 5. Check the history

```bash
# The incident controller deleted the Incidents, but the history of both failures stays: each report of a failure and of its end.
kubectl get incidentreports
```

```text
NAME                                   NODE                         AGENT                                                  REASON                 STATUS     AGE
01a2aca4-a100-7bde-acfb-ee4632c7a183   accelerator-health-worker    kube-accelerator-health-operator/health-check-client   DeviceFellOffBus       CRITICAL   9m
01a2aca6-75c0-7c02-8a89-671bbceaea4c   accelerator-health-worker    kube-accelerator-health-operator/health-check-client   DeviceFellOffBus       RESOLVED   7m
01a2acaa-1f40-7a55-aa26-0c477e3a1d66   accelerator-health-worker2   kube-accelerator-health-operator/health-check-client   GpuDoubleBitEccError   CRITICAL   3m
01a2acab-f400-7f7b-8360-24d1ad846604   accelerator-health-worker2   kube-accelerator-health-operator/health-check-client   GpuDoubleBitEccError   RESOLVED   1m
```

The name of each report is a new UUIDv7, so the list is in the order of time. A report that a health check sends again
gets a new IncidentReport.

### 6. Clean up

```bash
# Reset the demo. Then you can do it again from step 2.
# Each failure can change its state twice in 5 minutes. When you start again sooner, the health check client tries again every 30 seconds until the apiserver accepts its report.
kubectl annotate node accelerator-health-worker accelerator-health-worker2 health-check-client/incident-

# A flow that did not end keeps its Incident, for example after the end of the cool-down. Delete the Incidents that stay, with their requests.
# The deletion of an Incident does not change its node, so uncordon the nodes after the deletion.
kubectl delete incident accelerator-health-worker accelerator-health-worker2 --ignore-not-found
kubectl uncordon accelerator-health-worker accelerator-health-worker2

kubectl label node accelerator-health-worker accelerator-health-worker2 example.com/pool-
kubectl delete namespace training-demo inference-demo

# Or delete the environment
make dev-env-clean
```

## Learn More

The [documentation](docs/README.md) tells how to configure, operate and extend
the pipeline:

- [Overview](docs/OVERVIEW.md): what the pipeline is, how it works, and its
  known limits.
- [Integrations](docs/INTEGRATIONS.md): the quarantine marks, the Node
  conditions, the plugins and the drain modes.
- [Write an Agent](docs/agents.md): report the failures of your hardware to the
  incident gRPC API.
- [Write a Remediation Plugin](docs/remediation-plugin.md): do the recovery
  actions of the `RemediationRequest`s.
- [Configuration](docs/configuration/README.md): the chart values and the
  flags of each part, and the format of the policies.
- [Metrics](docs/METRICS.md): the Prometheus metrics and the alerts.

The [`examples`](examples) folder has an example of each custom resource. The
[`Makefile`](Makefile) has the targets of the development environment.
