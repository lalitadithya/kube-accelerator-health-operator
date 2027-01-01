# Preflight

## Overview

Preflight tests the hardware of a workload before the workload starts. The apiserver serves an admission webhook that
changes pods. The webhook adds checks to each new pod with a device that a `Preflight` rule of a `LifecyclePolicy`
matches. The checks run as init containers, after the init containers of the pod, and before its containers.

### Why Do You Need This?

The agents check the nodes while they run. Preflight adds a check at the start of each workload:

- **No gap**: a device can fail between the last check of an agent and the start of a job. Preflight checks it just
  before the job starts.
- **The real links**: a test of the links between the nodes of a job checks the fabric that the job uses.
- **A fast failure**: a bad link fails the pod in seconds, not after the job wasted hours.

When a check fails, the pod stays in `Init:Error`. The check can also report an incident for its node.

## How It Works

1. The kube-apiserver sends each new pod with a device to the webhook. The pods of the system namespaces and of the
   namespace of the release do not go to the webhook.
2. The webhook finds the top `Preflight` rule that matches the pod.
3. Each container of the Pod template of each test of the rule becomes a check of the pod.
4. The checks run in order, after the init containers of the pod.
5. Each check reports its incidents to the incident relay of the node-agent of its node.
6. When each check exits `0`, the containers of the pod start.

A pod with a device has a container with an extended resource, or a resource claim. The webhook reads and writes no
object at admission.

### What the Webhook Adds

Each check gets these parts:

- The devices of the pod: its resource claims, and the extended resources of its containers.
- The variable `NODE_NAME`, and the variable `INCIDENT_SERVICE_ADDRESS` with the unix address of the relay socket.
- A read-only `hostPath` volume of the folder of the relay socket.
- The variables of the workload whose names match `envPatterns` of the `ValidationTest`.
- The volume mounts of the workload whose names match `volumeMountPatterns` of the `ValidationTest`.
- The volumes and the image pull secrets of the Pod template of the test.

The pod also gets the label `accelerator-health.node.x-k8s.io/preflight: "true"`.

The webhook copies the name of each image pull secret, not the Secret. The pod finds the Secret in its own namespace.
Thus create a pull Secret with this name in each namespace of the workloads. Else the image of the check does not pull.

### Report a Failure

A check reports its incidents to the socket of the node-agent, with no token. By default, the node-agent sends each
incident with the status `INFO`, so the pipeline does not act on it. To quarantine the node of a failed check, use one
of these ways:

- Let the node-agent relay the status of each incident. See
  [The node-agent](node-agent.md#let-the-pipeline-act-on-relayed-incidents).
- Add an override rule that raises the incidents of a check that reports only its failures. A rule runs after the
  RBAC, so it can raise an `INFO` incident. Such a check sends no `RESOLVED`. Thus the rule raises only an
  incident with validation tests, whose pass resolves the impact:

```yaml
apiserver:
  overrideRules:
  - name: raise-preflight
    when: "report.agent == 'kube-accelerator-health-operator/node-agent' && report.reason == 'PreflightDcgmDiagFailed' && size(report.validationTests) > 0"
    override:
      status: CRITICAL
      recoveryLadder:
      - scope: NODE
        action: REBOOT
```

With `infoOnly`, the relay also sends the recovery of a check as `INFO`. A rule on the agent and the reason raises
that recovery to `CRITICAL` too, and starts a new response. For a check that reports its recovery, relay the statuses
of the check, and add no override rule.

### Gangs (Multi-node Checks)

A check of a job on many nodes needs the other pods of its gang. A `Preflight` rule with `gangDiscovery` finds the gang
of each pod:

| Type | The pod names its PodGroup in | The size of the gang comes from |
| --- | --- | --- |
| `Kubernetes` | `spec.schedulingGroup.podGroupName` | The native `PodGroup` of `scheduling.k8s.io`. |
| `PodGroup` | The annotations of `annotationKeys`, or the labels of `labelKeys` | `minCountExpr` on the `PodGroup` of `podGroupGVR`. |

The webhook refuses a pod of a gang rule that names no PodGroup. For a gang, the webhook adds:

- The gang ConfigMap as a read-only volume at `/etc/preflight`.
- The variables `GANG_ID`, `GANG_CONFIG_DIR`, `GANG_TIMEOUT_SECONDS`, `MASTER_PORT`, `POD_NAME` and `POD_IP`.
- The annotations of the rule, the PodGroup and the checks, which the preflight controller reads.

The preflight controller creates the ConfigMap `preflight-<gang ID>` of each gang, with its PodGroup as owner. It writes
these keys when the pods of the gang get their IPs:

| Key | Value |
| --- | --- |
| `gang_id` | The ID of the gang: `kubernetes-<namespace>-<podgroup>`, or `<name>-<namespace>-<podgroup>`. |
| `expected_count` | The size of the gang. |
| `master_addr` | The IP of the pod of rank 0. |
| `master_port` | `29500`, the port of the bootstrap of PyTorch distributed. |
| `peers` | A line `<pod>;<IP>;<rank>;<checks>` for each pod, in the order of the pod names. |

The controller writes no ConfigMap that it does not own. Kubernetes deletes the ConfigMap with its PodGroup. A
`ClusterRole` with the label `accelerator-health.node.x-k8s.io/aggregate-to-preflight: "true"` lets the preflight
controller read the PodGroups of a scheduler:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: preflight-volcano-pod-groups
  labels:
    accelerator-health.node.x-k8s.io/aggregate-to-preflight: "true"
rules:
- apiGroups: ["scheduling.volcano.sh"]
  resources: ["podgroups"]
  verbs: ["get"]
```

## Configuration

See [Preflight Configuration](configuration/preflight.md) for the rule, the tests and the webhook.

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: LifecyclePolicy
metadata:
  name: gpu-workloads
spec:
  rules:
  - name: team-gpu-pods
    trigger: Preflight
    match:
      all:
      - kind: Pod
        namespace: team-*
        expression: "pod.spec.containers.exists(c, has(c.resources.limits) && 'example.com/gpu' in c.resources.limits)"
    tests:
    - name: preflight-dcgm-diag
    gangDiscovery:
      type: Kubernetes
      timeout: 10m
```

## Key Features

### Opt-in by Namespace

A `Pod` rule reads only the pods of the namespaces of its glob. In a glob, `*` is any text and `?` is one character. The
apiserver adds the globs of all the `Preflight` rules to the match conditions of the webhook. Thus the kube-apiserver
sends no pod of another namespace to the webhook.

### Privileged Namespaces Only

The webhook mounts the folder of the relay socket with a `hostPath` volume. Thus preflight runs only in the namespaces
that allow `hostPath` volumes: the Pod Security level `privileged`. In another namespace, the admission refuses the
pod.

The level `privileged` turns off the checks of Pod Security for each pod of the namespace. Thus use preflight only in a
namespace whose writers you trust, such as a namespace of its own for the workloads with checks. Else, limit the pods
of the namespace with other admission rules, such as a `ValidatingAdmissionPolicy`. When you can do neither, do not use
preflight in that namespace.

### Fail Closed

The webhook has the failure policy `Fail`. When no apiserver answers, the kube-apiserver refuses each new pod that the
webhook matches. Run the apiserver with two or more replicas.

### The Entry of the Webhook

The chart holds the entry template of the webhook in the ConfigMap `preflight-webhook`. At its start, each apiserver
writes the entry of the `MutatingWebhookConfiguration` from the template and the `Preflight` rules. `/readyz` fails
until the write ends. A failed write stops the apiserver, and the kubelet starts it again.

## Known Limits

- Preflight runs only in the namespaces with the Pod Security level `privileged`.
- A check runs only the containers of a Pod template. A `Preflight` rule can name only tests with a Pod template. Else
  the rule stops the start of the apiserver. Another rule that names a test with a Pod template stops the start of the
  controller-manager: the validation controller does not run a Pod template.
- The start of the apiserver checks each container of a check as the API server does: a name that is a DNS label, an
  image, and the names of the variables, with the relaxed rule of Kubernetes. Else the API server would refuse each
  pod of the rule.
