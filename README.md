# kube-accelerator-health-operator

> [!CAUTION]
> Do not use this prototype in production. AI tools generated the code and the
> documentation of this prototype.

**A common health and remediation pipeline for accelerators in Kubernetes**

When a node or a GPU fails, the pipeline does these steps:

- **Quarantine**: it cordons the node.
- **Drain**: it evicts the pods of the node, or only the pods of the failed GPU.
- **Remediation**: it asks a remediation plugin to reboot the node or to reset
  the GPU. Then it waits for the end of the failure, for not more than the
  cool-down (10 minutes by default). After the end of the failure, it tests
  the node with the tests of its rule, also after the reset of a GPU. The
  condition `Remediated` is `True` when the tests pass, or when the rule names
  no test.
- **Release**: it uncordons the node after `Remediated` is `True`. When the
  remediation fails, the node stays cordoned. When the failure ends before the
  remediation starts, it uncordons the node with no test.

Each step records its progress in the `Incident` resource of the node. When
the policy turns a step off, the pipeline stops at that step. The apiserver
writes the `Incident` from the reports of the health checks. A user can change
only `spec.responsePaused` of an `Incident`: `true` pauses the quarantine, the
drain and the remediation of its node.

The incident controller deletes the `Incident` of a released node, and each
`Incident` with no activity for 14 days. The node owns its `Incident`, so the
garbage collector deletes the `Incident` of a deleted or replaced node. The
deletion of an `Incident` leaves the quarantine of its node. The incident
controller also writes each type of failure of an `Incident` as a condition of
the node, such as `NodeFailed`.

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
# The name of a request has a hash of the node and the entity that its step acts on, and the action.
REBOOT=$(printf '%s' accelerator-health-worker/Node/accelerator-health-worker | openssl dgst -sha256 -r | cut -c1-16)-reboot
kubectl wait --for=create remediationrequest/$REBOOT --timeout=5m
kubectl get nodes -L accelerator-health.node.x-k8s.io/state
kubectl -n kube-accelerator-health-operator logs -l accelerator-health.node.x-k8s.io/log-collector
kubectl get remediationrequest $REBOOT
```

```text
NAME                      ENTITY                      ACTION   ACCEPTED   SUCCEEDED   COOLOFF   AGE
7479d8cd29c5ce58-reboot   accelerator-health-worker   REBOOT                                    0s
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
  --for=jsonpath='{.status.conditions[?(@.type=="Remediated")].message}'="CoolOff: waiting up to 10m0s for the failure of Node accelerator-health-worker to resolve after the RemediationRequest $REBOOT"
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
RESET=$(printf '%s' "accelerator-health-worker2/gpu/$GPU" | openssl dgst -sha256 -r | cut -c1-16)-component-reset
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
NAME                               ENTITY                                     ACTION            ACCEPTED   SUCCEEDED   COOLOFF   AGE
393057c741d38af9-component-reset   gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71   COMPONENT_RESET                                    0s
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
  --for=jsonpath='{.status.conditions[?(@.type=="Remediated")].message}'="CoolOff: waiting up to 10m0s for the failure of gpu $GPU to resolve after the RemediationRequest $RESET"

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
22e1cf9b-4053-437c-a6a6-831a2c2fcbbf   accelerator-health-worker2   kube-accelerator-health-operator/health-check-client   GpuDoubleBitEccError   CRITICAL   3m
353531a0-9ae5-4666-8108-e7a221101917   accelerator-health-worker    kube-accelerator-health-operator/health-check-client   DeviceFellOffBus       RESOLVED   7m
54d11e23-4265-48ae-8239-c692ea5d3ed5   accelerator-health-worker    kube-accelerator-health-operator/health-check-client   DeviceFellOffBus       CRITICAL   9m
cecb269a-655f-4160-9d83-58960c36c2a6   accelerator-health-worker2   kube-accelerator-health-operator/health-check-client   GpuDoubleBitEccError   RESOLVED   1m
```

The name of each report is a new UUID. A report that a health check sends again gets a new IncidentReport.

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

## Learn more

- [`api/v1alpha1`](api/v1alpha1) has the custom resources, such as `Incident`,
  `IncidentReport` and the policies. The `PipelinePolicy` tells each step what
  to do. [`examples`](examples) has an example of each custom resource, and of
  the ConfigMap of the `ValidationTest`s.
- [`cmd`](cmd) has the three binaries of the pipeline. The `apiserver` serves the
  APIs, with two or more replicas. The `controller-manager` runs all the
  controllers in one process. The `node-agent` runs on each node, and writes
  the devices of each pod to the annotation of the pod. It ports the pod device
  mapper of [NVSentinel](https://github.com/NVIDIA/NVSentinel). A
  `ValidatingAdmissionPolicy` lets it change only this annotation, and only on
  the pods of its node.
- The chart value `nodeAgent.deviceKinds` sets the device kinds of the
  `DeviceConfiguration`: a YAML file of the API that the node-agent and the
  drainer read. A partial drain moves only the pods of a failed device.
- The node-agent also serves the incident gRPC API on the unix socket
  `/var/run/accelerator-health/incident-service.sock` of its node. It relays
  each call to the apiserver with its own token, for its own node, and with
  the status `INFO`. Thus the pipeline does not act on these incidents. To let
  the pipeline act on them, do both steps. Bind the `ServiceAccount`
  `node-agent` to the `Role` `reporter-incidents-all`. Then set the chart value
  `nodeAgent.incidentRelay.infoOnly` to `false`.
- The chart value `validationTests.configMaps` lists the ConfigMaps of the
  `ValidationTest`s, with one test in each key. A `ValidationTest` is a YAML
  file of the API, and no custom resource. The controller-manager and the
  apiserver read the tests when they start. A test that is not valid, two tests
  with one name, or a rule that names a test of no ConfigMap stops their start.
- A `Preflight` rule of a `LifecyclePolicy` adds checks to each pod with a
  device that it matches. A check is a container of a Pod template of a test of
  the rule. The checks run before the containers of the pod. The apiserver
  serves this preflight webhook. A check reports the faults of its node to the
  socket of the node-agent, so the faults have the status `INFO` by default.
  The webhook mounts the folder of the socket with a `hostPath` volume. Thus
  preflight runs only in the namespaces that allow `hostPath` volumes: the Pod
  Security level `privileged`. A CSI volume comes later.
- For a `Preflight` rule with a gang discovery, the preflight controller makes
  a ConfigMap for each gang, with its PodGroup as owner. It writes the size of
  the gang and its peers into it, and writes no ConfigMap that it does not own.
- A `NewNode` rule of a `LifecyclePolicy` runs its tests on the new nodes that
  it matches. A new node has the gate taint of the chart value
  `controllerManager.lifecycle.newNodeGateTaint`, which the kubelet sets at
  registration. The lifecycle controller puts the new nodes into batches of
  the chart value `controllerManager.lifecycle.newNodeBatchPeriod`, one batch
  for each value of the `groupBy` label. Each batch gets one
  `ValidationRequest`, and each node gets the condition `NewNodeValidated`.
  After the request succeeds, the lifecycle controller removes the gate taint
  and sets the condition `True`. A node of a failed request keeps its gate
  taint, and its condition is `False`.
- The chart value `controllerManager.lifecycle.readinessCriteria` lists the
  readiness criteria of the new nodes: CEL expressions on the node and its
  `ResourceSlice`s. A test of a new node starts only when the node meets each
  criterion. [`examples/readinessconfiguration.yaml`](examples/readinessconfiguration.yaml)
  has the criteria of NVSentinel.
- A runner test with `supportsBatchingNodes` runs once on all the nodes of a
  `ValidationRequest`, such as the new nodes of a rack. The API server checks
  each test resource with strict field validation. A field that the CRD of the
  runner does not have fails the test. When the lifecycle controller ends an
  attempt early, the nodes of the attempt stay busy until its test resource is
  gone.
- The lifecycle controller watches no test resource. It checks a running test
  each minute, or at the timeout of the test when that comes first. The chart
  value `controllerManager.lifecycle.testCheckPeriod` sets this period.
- [`proto/v1/incident.proto`](proto/v1/incident.proto) has the gRPC API that
  health checks use to report incidents. The apiserver serves it over TLS. Each
  health check sends the token of its pod. Keep the default load balancer
  `pick_first` of gRPC in a health check: the apiserver closes a connection
  after 30 seconds with no call.
- RBAC decides each call. Bind the `ServiceAccount` of a health check to a
  `Role` of the chart in the namespace `kube-accelerator-health-operator`. The
  `Role` `reporter-incidents-info` allows the `INFO` incidents of the node of
  the pod, and `reporter-incidents-all` allows all the incidents of that node.
  The `Role` `admin-incidents-all` allows the incidents of each node: a call
  names its node in the gRPC metadata key `accelerator-health-node`. The
  `RoleBinding` can name a `ServiceAccount` of another namespace:

  ```yaml
  apiVersion: v1
  kind: ServiceAccount
  metadata:
    name: gpu-health-check
    namespace: monitoring
  ---
  apiVersion: rbac.authorization.k8s.io/v1
  kind: RoleBinding
  metadata:
    name: gpu-health-check
    namespace: kube-accelerator-health-operator
  roleRef:
    apiGroup: rbac.authorization.k8s.io
    kind: Role
    name: reporter-incidents-all
  subjects:
    - kind: ServiceAccount
      name: gpu-health-check
      namespace: monitoring
  ```
- A NetworkPolicy of the chart lets each pod of the namespace
  `kube-accelerator-health-operator` get calls only from this namespace. Each
  source can call the secure port of the apiserver, for the preflight webhook
  and, in the MongoDB mode, the API of the Incidents. Add a NetworkPolicy for
  each caller of another namespace: the gRPC port `50051` for your own health
  checks, and the metrics ports for Prometheus.
- The apiserver writes an `audit.k8s.io/v1` event for each call of the incident
  gRPC API, also for a refused call. In the MongoDB mode, it also writes an
  event for each request of its API. The chart value `apiserver.audit.policy`
  sets the audit policy. A rule with the level `None` and the verb `report`
  removes the events of the calls.
- Each apiserver pod writes its audit events to the file `<pod name>.log` in
  the folder `/var/log/kube-accelerator-health-operator/audit` of its node, the
  chart value `apiserver.audit.logDir`. A node log shipper must collect this
  folder. The apiserver rotates the file at 100 MB, and keeps 10 compressed
  files for not more than 30 days. At its start, it removes the audit files of
  the folder that are older than 30 days, also the files of deleted pods.
- The apiserver checks each incident of a call before the rate limits, and
  refuses the whole call for one bad incident. A call has at most 10
  incidents, and an incident has at most 10 impacts: report more entities in
  more calls. A device ID or name has only letters, digits, `.`, `_`, `:`, `-`
  and `/`, and no `..`. GPU UUIDs, MIG IDs and PCI addresses have this form. A
  call that loses a race with another write of the `Incident` gets
  `UNAVAILABLE`: send it again.
- The apiserver does not process an incident with the status `INFO` or with
  `dry_run` set: with the history on, it keeps only its report. It merges each
  other incident into the failures of the Incident, and drops the new impacts of
  a failure that no rule selects. It never drops the end of a failure.
- The chart value `apiserver.overrideRules` lists the override rules of the
  incident service, as in
  [`examples/overrideconfiguration.yaml`](examples/overrideconfiguration.yaml).
  Each rule reads `report`, an incident of a call as its `IncidentReport` has
  it. The first rule that matches an incident sets its `status`, its
  `recoveryLadder`, or both. The rules run after the authentication, the RBAC
  and the validation, so a rule can raise an `INFO` incident.
- A call that an override rule makes invalid gets the reply of the validation.
  The rate limits count the call as the agent sent it. The history keeps the
  changed incident, with the rule in the annotation
  `accelerator-health.node.x-k8s.io/override-rule` of its `IncidentReport`. A
  change of the rules can give a fault of an `Incident` another ladder: then
  the apiserver refuses its reports, as for an agent.
- Each replica of the apiserver allows 2 reports a minute for each node, and 4
  more reports a minute with only `INFO` incidents. It allows 2 changes of each
  fault that an agent reports for a node or a device in 5 minutes. The chart
  values `apiserver.grpc.primaryRateLimit` and
  `apiserver.grpc.secondaryRateLimit` set these limits, or turn them off.
- The quarantine, drainer, logcollector, remediation and incident controllers
  write a `Warning` Event on the `Incident` for each failed pass:
  `kubectl describe incident <node>` shows them. Each controller writes at
  most 5 Events a second and drops the others. The logs keep each error.
- The chart value `controllerManager.remediation.coolDown` sets the cool-down
  of the remediation.
- When a step of the recovery ladder fails, the remediation does the next
  step. After a failed test, only a later passed test releases the node. A
  failed test of a GPU goes on to a next step on the node only with tests from
  the health check. The failure of a GPU can end before its repair fails, and
  the next step can act on the node. Then the pipeline uncordons the node with
  no test, but a failed test before the repair keeps the node cordoned.
- The release removes the cordon of the quarantine, also when an admin
  cordoned the node before the failure, for example for maintenance. If you
  cordon nodes for maintenance, configure the quarantine of the
  `PipelinePolicy` with a taint, not with a cordon. Then the release removes
  only the taint of the quarantine.
- The chart value `apiserver.history.enabled` turns on the history of step 5.
  The chart default is off, and the development environment turns it on.
- The chart value `apiserver.mongodb.enabled` keeps the `Incident` and the
  `IncidentReport` resources in MongoDB, through the apiserver, in place of
  custom resources.
- The chart value `apiserver.mongodb.tlsSecret.name` names a Secret with the
  CA of MongoDB in `ca.crt`. With `tls.crt` and `tls.key`, the apiserver uses
  this client certificate for the X.509 authentication, and loads it again
  when it changes.
- The [`Makefile`](Makefile) has the targets of the development environment.
