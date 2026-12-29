# Log Collection

## Overview

The log collection stage collects the logs of a drained node in a pod, before the remediation changes the node. A
reboot or a reset can remove the state that tells why the node failed. The stage keeps a copy of the logs first.

### Why Do You Need This?

- **Root cause**: the logs of the kernel and of the drivers tell why a device failed.
- **Support cases**: a vendor asks for the logs of the failure.
- **A record before the repair**: the remediation can reboot the node, and the logs of the node can go.

## How It Works

The logcollector controller acts on an `Incident` with `Drained` `True` at its generation. It skips a deleted or a
paused `Incident`:

1. It finds the top rule of the `PipelinePolicy`s with a log collection section that matches the open entry.
2. With `enabled: true`, it creates one pod on the node from the pod file of the controller-manager.
3. It waits for the pod to end, for not more than 5 minutes. It writes `LogCollected` in this time only after an
   error or a wait for a circuit breaker.
4. It sets `LogCollected` to `True`, and the remediation starts.

The stage has these outcomes:

| Case | `LogCollected` | Message |
| --- | --- | --- |
| No rule turns the log collection on. | `True` | `No rule turns the log collection on` |
| The pod runs, after an error or a wait for a circuit breaker. | `False`, `InProgress` | `Collecting the logs of the node in the pod <name>` |
| The pod ended, with success or failure. | `True` | `The pod <name> of the log collection ended with the phase <phase>` |
| The pod ran for 5 minutes. | `True` | `The pod <name> of the log collection timed out after 5m0s` |
| The API server refused the pod. | `True` | `The API server refused the pod <name> of the log collection: <error>` |
| Another error, such as a timeout of the API server. The controller tries again. | `False`, `InProgress` | `Collecting the logs of the node in the pod <name>: <error>` |
| The plan fails, such as a rule that fails to evaluate. The controller tries again. | `False`, `InProgress` | `Cannot plan the log collection: <error>` |

The log collection never stops the remediation. A failed or a refused pod also gives `True`, and the message tells
why. With no rule on, the stage still sets `LogCollected` to `True`. Thus the remediation needs the logcollector
controller to run, also when you collect no logs.

### The Pod

Over the pod file, the controller sets these fields:

- The name `log-collector-<incident UID>-<entry type>-<occurrence>`, in lower case.
- The namespace of the release.
- The label `accelerator-health.node.x-k8s.io/log-collector: "true"`.
- The `Incident` as the controller of the pod, so the garbage collector deletes the pod with the `Incident`.
- `spec.nodeName`: the node of the `Incident`.
- `spec.activeDeadlineSeconds`: 300.

The controller makes one pod for each occurrence of an entry: the number of times the impacts of the entry opened. A
new impact, a repeated failure, or an escalation to a new entry type gets a new pod. The controller never deletes a
pod, and makes a deleted pod again.

## What Logs Are Collected

The default pod of the chart prints the last 200 lines of these system logs of the node:

- `/var/log/kern.log`
- `/var/log/syslog`
- `/var/log/messages`

The pod runs as root with only the capability `DAC_READ_SEARCH`, and mounts `/var/log` of the node read-only. Its
ServiceAccount `log-collector` has no API rights.

Read the logs of the pod:

```bash
kubectl -n kube-accelerator-health-operator logs -l accelerator-health.node.x-k8s.io/log-collector
```

The pod goes with its `Incident`. The incident controller deletes an `Incident` after the release of its node. Thus a
node log shipper must collect the logs of these pods. Else your pod must upload the logs to a store of your own.

## Configuration

### Turn the Log Collection On

Add a log collection section to a rule of a `PipelinePolicy`:

```yaml
rules:
- name: training
  match:
    all:
    - kind: Incident
      expression: incident.type in ['NodeFailed', 'DeviceFailed']
  quarantine:
    enabled: true
    cordon: {}
  drain:
    enabled: true
    policies:
    - mode: Evict
  logCollection:
    enabled: true
```

### The Pod File

The chart value `controllerManager.logCollector.podSpec` is the spec of the pod. The chart writes it to the pod file
`--log-collector-pod-file`, a `v1` `Pod`. Replace it with a pod of your own. For example, your pod can upload a vendor
bug report:

```yaml
controllerManager:
  logCollector:
    podSpec:
      serviceAccountName: log-collector
      automountServiceAccountToken: false
      restartPolicy: Never
      tolerations:
      - operator: Exists
      containers:
      - name: log-collector
        image: registry.example.com/node-log-uploader:1.0
        env:
        - name: NODE_NAME
          valueFrom:
            fieldRef:
              fieldPath: spec.nodeName
```

The pod runs on a quarantined node, so tolerate each taint of your quarantine sections. The pod gets the node only.
A pod that needs the failure reads it from the `Incident` of the node. Such a pod needs a token and the right to get
`incidents`: give it a ServiceAccount of its own with `automountServiceAccountToken: true`, and bind a `ClusterRole` to
it. In the database mode, use the group `api.accelerator-health.node.x-k8s.io`. Keep the default pod with no token and
no rights.

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: log-uploader
  namespace: kube-accelerator-health-operator
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: log-uploader
rules:
- apiGroups: ["accelerator-health.node.x-k8s.io"]
  resources: ["incidents"]
  verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: log-uploader
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: log-uploader
subjects:
- kind: ServiceAccount
  name: log-uploader
  namespace: kube-accelerator-health-operator
```

Then set `serviceAccountName: log-uploader` and `automountServiceAccountToken: true` in the pod file.

The default pod requests 10m of CPU and 16Mi of memory, with limits of 20m and 64Mi. The CPU limit can slow a large
collection. To give the pod more CPU, raise the request and the limit together. The controller does not change the
resources of your pod.

| Flag | Chart value | Default | Description |
| --- | --- | --- | --- |
| `--log-collector-pod-file` | `controllerManager.logCollector.podSpec` | The chart pod | The YAML file of the pod: a `v1` `Pod`. |
| `--log-collector-namespace` | The namespace of the release | The namespace of the pod | The namespace of the log collector pods. |
| `--logcollector-qps` | `controllerManager.logCollector.qps` | `300` | The QPS of the client of the controller. |
| `--logcollector-burst` | `controllerManager.logCollector.burst` | `600` | The burst of the client of the controller. |
| `--logcollector-concurrent-reconciles` | `controllerManager.logCollector.concurrentReconciles` | `16` | The passes that run at the same time. The chart sets `64`. |
| `--logcollector-normal-event-qps` | `controllerManager.logCollector.normalEventQPS` | `5` | The most `Normal` Events that the controller writes each second. `0` writes none. See [Read the Events of a Stage](INTEGRATIONS.md#read-the-events-of-a-stage). |

## Key Features

### Automatic Collection

The stage collects the logs of each drained node that a rule selects, with no operator.

### Bounded Time

The pod has a deadline of 5 minutes. A slow pod cannot hold the remediation for more than 5 minutes.

### Restricted Access

The default pod reads only `/var/log`, and its ServiceAccount has no API rights. The `Incident` owns the pod, so the
pod goes with the `Incident`.

### Circuit Breakers

The stage checks the [circuit breakers](circuit-breaker.md) of the policy of its rule before it makes a pod. While a
breaker of the policy is `TRIPPED`, the stage makes no pod. A collection that runs, or a collection of a changed
`Incident`, waits: `LogCollected` becomes `False` with the reason `InProgress` and the message
`Waiting for a circuit breaker`. A collection that ended keeps its condition. The collection goes on after the reset
of the breaker and a restart. The `Incident` keeps the policy in `status.logCollection.policy`.
