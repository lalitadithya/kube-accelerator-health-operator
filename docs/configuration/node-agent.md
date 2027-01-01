# Node-agent Configuration

## Overview

The node-agent runs on each node as a DaemonSet. It writes the devices of each pod to the annotation of the pod. It also
relays the incidents of the checks of its node to the apiserver. This document describes its chart values and its
flags. See [The node-agent](../node-agent.md) for how it works.

## Configuration Reference

### Device Kinds

```yaml
nodeAgent:
  deviceKinds:
    gpu:
      devices:
      - driver: gpu.example.com
        deviceClasses: ["gpu.example.com"]
        entityValueAttribute: uuid
      - resourceNames: ["example.com/gpu", "example.com/gpu.shared"]
        replicaSeparator: "::"
```

The value `nodeAgent.deviceKinds` is the `spec.kinds` of a `DeviceConfiguration`. The node-agent records the devices of
these kinds, and the drainer reads the same file. Each key is a device kind: the component kind of the incidents, in
lowercase letters only, such as `gpu`.

Each kind lists the ways that a pod gets a device of the kind. An entry is a device plugin or a DRA driver:

| Field | Entry | Description |
| --- | --- | --- |
| `resourceNames` | Device plugin | The exact resource names that the pods request, such as `example.com/gpu`. |
| `replicaSeparator` | Device plugin | The separator of the replica suffix of a shared device. The node-agent records the ID before it. |
| `driver` | DRA | The name of the DRA driver that the kubelet reports for an allocated device. |
| `deviceClasses` | DRA | The `DeviceClass` names that the pods use in their claims. |
| `entityValueAttribute` | DRA | The attribute of the device in the `ResourceSlice` whose value is the ID in the incidents, such as `uuid`. |

These errors stop the start of the node-agent and of the controller-manager:

- A kind with letters that are not lowercase, or with no entry.
- An entry with both `resourceNames` and DRA fields, or with none of them.
- A DRA entry with no `driver`, `deviceClasses` or `entityValueAttribute`.
- A resource name, a driver or a `DeviceClass` under two kinds.
- A resource name with two replica separators, or a driver with two attributes.
- A field that the API does not have.

The ID of a device in the annotation must be the ID that the agents send in the incidents. For a DRA driver, choose the
attribute that holds this ID.

### Incident Relay

```yaml
nodeAgent:
  incidentRelay:
    hostDir: /var/run/accelerator-health
    infoOnly: true
```

| Value | Flag | Description |
| --- | --- | --- |
| `incidentRelay.hostDir` | `--incident-relay-socket` | The folder of the host with the unix socket `incident-service.sock` of the relay. |
| `incidentRelay.infoOnly` | `--incident-relay-info-only` | Relay each incident with the status `INFO`. The default is `true`. |

To let the pipeline act on the relayed incidents, do both steps. Set `infoOnly` to `false`. Bind the ServiceAccount
`node-agent` to the `Role` `reporter-incidents-all`.

The chart sets the flags of the call to the apiserver:

| Flag | Value |
| --- | --- |
| `--incident-service-address` | `apiserver.<namespace>.svc:<apiserver.grpcPort>` |
| `--incident-service-ca-file` | The CA of the ConfigMap `apiserver-ca`. |
| `--incident-service-token-file` | A projected token of the pod for the audience of the API. A missing or empty file stops the start. The relay reads the file again for each call, because the kubelet renews it. |

### Kubelet

```yaml
nodeAgent:
  kubeletRootDir: /var/lib/kubelet
```

The node-agent reads the pods of its node from the kubelet, on the port 10250 of the node IP. It sends the token of
its pod. It reads the devices of each pod from the PodResources socket under `kubeletRootDir`. Set the `--root-dir` of
your kubelet when it differs.

### Scheduling, Resources and Logs

```yaml
nodeAgent:
  nodeSelector: {}
  tolerations: []
  affinity: {}
  updateStrategy:
    type: RollingUpdate
    rollingUpdate:
      maxUnavailable: 5%
  resources:
    requests:
      cpu: 10m
      memory: 32Mi
    limits:
      cpu: 20m
      memory: 128Mi
  logLevel: 2
  metricsPort: 2112
  healthPort: 8081
  kubeAPIQPS: 5
  kubeAPIBurst: 10
```

| Value | Flag | Description |
| --- | --- | --- |
| `nodeSelector`, `tolerations`, `affinity` | | Where the node-agent runs. Select each node with a device. |
| `updateStrategy` | | The update strategy of the `DaemonSet`. A rollout replaces up to 5% of the pods at one time. `maxSurge` must be 0: the old pod removes the socket of the relay when it stops, also when a new pod listens on it. The chart refuses another value. |
| `resources` | | The CPU and the memory of each node-agent pod. |
| `logLevel` | `--v` | The log verbosity. At 2, the node-agent logs each change of an annotation. |
| `metricsPort` | `--metrics-bind-address` | The port of the metrics endpoint, with HTTP. |
| `healthPort` | `--health-probe-bind-address` | The port of `/healthz` and `/readyz`. |
| `kubeAPIQPS`, `kubeAPIBurst` | `--kube-api-qps`, `--kube-api-burst` | The QPS and the burst of the client of the API server. |

The chart also sets `--node-name` and `--kubelet-host` from the node of the pod, and `--device-config` from
`deviceKinds`.

The CPU limit is two times the CPU request. A burst of pod changes can then slow the node-agent. To give it more CPU,
raise the request and the limit together.

## RBAC

The node-agent has the ServiceAccount `node-agent`. It reads the `ResourceSlice`s, and the pods of its node from the
kubelet with the subresource `nodes/pods`. It patches the pods, and reads no pod from the API server. The
`ValidatingAdmissionPolicy` `<namespace>-node-agent` lets it change only the device annotation, and only on the pods of
its own node: the node of its token. The policy refuses a request with no node in its token.

### Accepted Risks

The team accepts these risks:

- All the node-agent pods share one ServiceAccount, and RBAC has no rule for one node. Thus the token of a node-agent
  can read the `/pods` endpoint of each kubelet. It can also list each `ResourceSlice` of the cluster. With the token
  of one node, a root user can read the pod specs and the devices of the other nodes. The risk stays until a portable
  identity for each node exists.
- The node-agent does not check the certificate that the kubelet serves, as NVSentinel v1.37.0 does not. A kubelet can
  serve a self-signed certificate. Thus a user who takes the address of the kubelet on the node can answer the reads
  of the node-agent.

The requests of the node-agent pods go to the priority level of the pipeline, in one flow. See
[API Priority and Fairness](controller-manager.md#api-priority-and-fairness).
