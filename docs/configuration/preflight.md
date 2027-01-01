# Preflight Configuration

## Overview

Preflight adds checks to the pods of the workloads before they start. A `Preflight` rule of a `LifecyclePolicy` selects
the pods, and names the tests whose containers become the checks. This document describes the rule, the tests, the
gangs and the webhook. See [Preflight](../preflight.md) for how it works.

## The Preflight Rule

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: LifecyclePolicy
metadata:
  name: gpu-workloads
spec:
  rules:
  - name: team-gpu-pods
    priority: 10
    trigger: Preflight
    match:
      all:
      - kind: Pod
        namespace: team-*
        expression: "pod.spec.containers.exists(c, has(c.resources.limits) && 'example.com/gpu' in c.resources.limits)"
    tests:
    - name: preflight-dcgm-diag
    - name: preflight-nccl-allreduce
    gangDiscovery:
      type: Kubernetes
      timeout: 10m
```

| Field | Description |
| --- | --- |
| `trigger` | `Preflight`. |
| `match` | `Pod` conditions. Each condition reads the variable `pod`: the metadata and the spec of the pod. |
| `match.*.namespace` | A glob of the namespaces of the pods that the condition reads, with `*` and `?`. |
| `tests` | The `ValidationTest`s whose containers become the checks, in order. |
| `gangDiscovery` | How the core finds the gang of a pod, for checks across nodes. |

The top `Preflight` rule that matches a pod with a device decides. A rule over the CEL cost limit, or a rule that fails
before the top rule, refuses the pod.

## The Tests of a Check

A test of a `Preflight` rule needs a template of a `v1` `Pod`. The webhook takes only these fields of its spec:
`containers`, `volumes` and `imagePullSecrets`. It copies the name of each pull secret, so a Secret with this name
must exist in the namespace of each workload. Each container of the template becomes a check:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: preflight-dcgm-diag
spec:
  template:
    apiVersion: v1
    kind: Pod
    spec:
      containers:
      - name: preflight-dcgm-diag
        image: registry.example.com/preflight-dcgm-diag:1.0
        env:
        - name: DCGM_DIAG_LEVEL
          value: "2"
  envPatterns: ["NCCL_*", "CUDA_DEVICE_ORDER"]
  volumeMountPatterns: ["dev-shm"]
```

| Field | Description |
| --- | --- |
| `envPatterns` | The globs of the names of the variables of the workload that each check copies. |
| `volumeMountPatterns` | The globs of the names of the volume mounts of the workload that each check copies. |

These errors stop the start of the apiserver:

- A test of no file.
- A test with no Pod template, or with a `plugin`.
- A template with other fields of the spec.

### The Variables of a Check

| Variable | Value |
| --- | --- |
| `NODE_NAME` | The node of the pod. |
| `INCIDENT_SERVICE_ADDRESS` | The unix address of the socket of the incident relay, such as `unix:///var/run/accelerator-health/incident-service.sock`. |
| `GANG_ID` | The ID of the gang. Only with a gang. |
| `GANG_CONFIG_DIR` | `/etc/preflight`: the folder of the gang ConfigMap. Only with a gang. |
| `GANG_TIMEOUT_SECONDS` | The `timeout` of the gang discovery, in seconds. Only with a gang. |
| `MASTER_PORT` | `29500`. Only with a gang. |
| `POD_NAME`, `POD_IP` | The name and the IP of the pod. Only with a gang. |

A check reports its incidents to `INCIDENT_SERVICE_ADDRESS` with the incident gRPC API, with no token. See
[Write an Agent](../agents.md#report-from-the-socket-of-the-node).

## Gang Discovery

```yaml
gangDiscovery:
  type: PodGroup
  timeout: 10m
  name: volcano
  annotationKeys:
  - scheduling.k8s.io/group-name
  podGroupGVR:
    group: scheduling.volcano.sh
    version: v1beta1
    resource: podgroups
  minCountExpr: podGroup.spec.minMember
```

| Field | Description |
| --- | --- |
| `type` | `Kubernetes` for the native PodGroups, or `PodGroup` for a scheduler with a PodGroup custom resource. |
| `timeout` | How long the checks of a pod wait for the other pods of the gang: from `1m` to `1h`. |
| `name` | The name of the scheduler. Only for `PodGroup`. |
| `annotationKeys` | The pod annotations that name the PodGroup, in order. Only for `PodGroup`. |
| `labelKeys` | The pod labels that name the PodGroup. Only for `PodGroup`. |
| `podGroupGVR` | The group, version and resource of the PodGroups of the scheduler. Only for `PodGroup`. |
| `minCountExpr` | A CEL expression on the variable `podGroup` that returns the size of the gang. Only for `PodGroup`. |

A `PodGroup` scheduler needs `name`, `podGroupGVR`, `minCountExpr`, and `annotationKeys` or `labelKeys`. The type
`Kubernetes` takes none of them: the pod names its native PodGroup in `spec.schedulingGroup.podGroupName`.

The start of the apiserver and of the controller-manager stops on a key of `annotationKeys` or `labelKeys` that is not
a qualified name. It also stops on a `minCountExpr` that returns no number: the result must be an `int`, a `double`, or
a field of `podGroup`.

The preflight controller reads the PodGroups. The chart gives it the right to get the native PodGroups. For the
PodGroups of a scheduler, add a `ClusterRole` with the label
`accelerator-health.node.x-k8s.io/aggregate-to-preflight: "true"`. See [Gangs](../preflight.md#gangs-multi-node-checks).

## The Webhook

The chart holds the entry template of the webhook in the ConfigMap `preflight-webhook`. At its start, each apiserver
adds the match conditions of the rules, and writes the entry of the `MutatingWebhookConfiguration`:

| Part | Value |
| --- | --- |
| Path | `/preflight/mutate` on the Service `apiserver`, port 443. |
| Operations | The create of a pod. |
| Namespaces | Each namespace but `kube-system`, `kube-public`, `kube-node-lease` and the namespace of the release. |
| Match conditions | The namespaces of the globs of the rules, and a pod with an extended resource or a resource claim. |
| Failure policy | `Fail`. |
| Timeout | 10 seconds. |

`Preflight` rules need the entry template and its CA bundle:

- With no `--preflight-webhook-template`, the kube-apiserver sends no pod to the webhook.
- With no CA bundle in the template, the kube-apiserver cannot check the certificate of the webhook.

The chart sets the template, with the CA bundle of `apiserver.tls.caBundle`. When you run the apiserver with no chart,
set them, else the `Preflight` rules stop the start.

### Namespaces

The webhook mounts the folder of the relay socket with a `hostPath` volume. Thus preflight runs only in the namespaces
with the Pod Security level `privileged`. This level turns off the checks of Pod Security for each pod of the
namespace. Label only a namespace whose writers you trust, or limit its pods with other admission rules. See
[Privileged Namespaces Only](../preflight.md#privileged-namespaces-only).

```bash
kubectl label namespace team-a pod-security.kubernetes.io/enforce=privileged
```

## Flags

| Flag | Chart value | Default | Description |
| --- | --- | --- | --- |
| `--preflight-qps` | `controllerManager.preflight.qps` | `200` | The QPS of the client of the preflight controller. |
| `--preflight-burst` | `controllerManager.preflight.burst` | `400` | The burst of the client of the preflight controller. |
| `--preflight-concurrent-reconciles` | `controllerManager.preflight.concurrentReconciles` | `16` | The reconciles that run at the same time. |

For the flags of the apiserver, see [Apiserver Configuration](apiserver.md#preflight-webhook).
