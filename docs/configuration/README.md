# Configuration

This section has the configuration guides for the operators of the pipeline. The Helm chart
[`deploy/kube-accelerator-health-operator`](../../deploy/kube-accelerator-health-operator) installs the three binaries.
Its [`values.yaml`](../../deploy/kube-accelerator-health-operator/values.yaml) has a comment for each value.

## Install the Chart

The chart needs Kubernetes 1.34 or later, and two values: the certificate of the apiserver and its CA. The namespace
of the release needs the Pod Security level `privileged`. The node-agent, the apiserver and the default log collector
pod mount `hostPath` folders. The init container of the apiserver runs as root.

```bash
kubectl create namespace kube-accelerator-health-operator
kubectl label namespace kube-accelerator-health-operator pod-security.kubernetes.io/enforce=privileged
helm install kube-accelerator-health-operator deploy/kube-accelerator-health-operator \
  --namespace kube-accelerator-health-operator \
  --set image.repository=registry.example.com/kube-accelerator-health-operator \
  --set image.tag=dev \
  --set apiserver.tls.secretName=apiserver-tls \
  --set-file apiserver.tls.caBundle=ca.crt
```

| Value | Description |
| --- | --- |
| `apiserver.tls.secretName` | The Secret of type `kubernetes.io/tls` with the certificate of the Service `apiserver`, and its key. |
| `apiserver.tls.caBundle` | The PEM bundle of the CA of the certificate. The kube-apiserver and the agents check the certificate with it. |

The certificate needs the DNS names of the Service `apiserver`: `apiserver`, `apiserver.<namespace>`,
`apiserver.<namespace>.svc` and `apiserver.<namespace>.svc.cluster.local`. One certificate serves each port of the
apiserver. The chart writes the CA to the ConfigMap `apiserver-ca` for the agents.

The `HorizontalPodAutoscaler` of the apiserver needs the resource metrics API `metrics.k8s.io`, such as from the
metrics-server. See [Replicas and Resources](apiserver.md#replicas-and-resources).

## Uninstall the Chart

The incident controller keeps a finalizer on each `Incident` while the `Node` has its conditions or its state label.
Thus delete the `Incident`s first, while the controller-manager runs. Then uninstall the release:

```bash
kubectl delete incidents --all
helm uninstall kube-accelerator-health-operator --namespace kube-accelerator-health-operator
```

When the controller-manager stops first, the `Incident`s keep their finalizer. A report can also create an `Incident`
after the delete. In the CRD mode, the CRD of the `Incident`s then stays in the state `Terminating`. To end it, remove
the finalizer of each `Incident` that stays. Then remove the conditions and the label from the `Node`s yourself:

```bash
kubectl get incidents -o name | xargs -r -n 1 kubectl patch --type merge -p '{"metadata":{"finalizers":null}}'
```

The delete of an `Incident` leaves the quarantine of its node. Uncordon the node, and remove the taint and the label of
the quarantine: see [No Finalizer](../quarantine.md#no-finalizer). In a database mode, the data stays in the database.
Helm keeps the CRDs of the folder `crds` of the chart, such as the CRD of the `PipelinePolicy`s.

The uninstall also leaves two folders on the nodes:

- The audit files, in `apiserver.audit.logDir` on each node of an apiserver pod. Ship the files that you need first.
- The socket of the incident relay, in `nodeAgent.incidentRelay.hostDir` on each node of a node-agent pod.

Remove these folders with the tool that configures your nodes, or with a `DaemonSet` that mounts them.

## Global Configuration

These values apply to all the parts of the chart.

### Image

The apiserver, the controller-manager and the node-agent use one image. An empty tag uses the `appVersion` of the
chart.

```yaml
image:
  repository: kube-accelerator-health-operator
  tag: ""
  pullPolicy: IfNotPresent
imagePullSecrets: []
```

### Log Format

The log format of the binaries: `json` or `text`. The JSON lines have the module and the version of the binary.

```yaml
logFormat: json
```

### Node Scheduling

The default values run the apiserver and the controller-manager on the control plane node of the development
environment. Set the node selectors and the tolerations of your cluster. Helm merges a map of your values with the
default map, so `nodeSelector: {}` keeps the default selector. Set `null` to remove it:

```yaml
apiserver:
  nodeSelector: null
  tolerations: []
controllerManager:
  nodeSelector: null
  tolerations: []
nodeAgent:
  nodeSelector:
    example.com/accelerator: "true"
  tolerations:
  - operator: Exists
```

### Pod Metadata, Affinity and Environment

Each workload has the values `affinity`, `podAnnotations`, `podLabels` and `extraEnv`. The chart adds them to the
pods and to the container:

```yaml
apiserver:
  affinity: {}
  podAnnotations: {}
  podLabels: {}
  extraEnv:
  - name: HTTPS_PROXY
    value: http://proxy.example.com:3128
controllerManager:
  podAnnotations:
    example.com/team: health
nodeAgent:
  podLabels:
    example.com/team: health
```

Keep the labels that select the pods out of `podLabels`: `app.kubernetes.io/name`, `app.kubernetes.io/instance` and
`app.kubernetes.io/component`.

### Pod Priority

```yaml
# The PriorityClass of the pods on each node: the node-agent and the default log collector pod.
priorityClassName: ""
# The PriorityClass of the apiserver and the controller-manager.
systemPriorityClassName: ""
```

### SELinux

The SELinux options of each pod of the chart, such as `{type: spc_t}`:

```yaml
seLinuxOptions: {}
```

### Validation Tests

The ConfigMaps of the `ValidationTest`s, with one test in each key. See
[ValidationTest Configuration](validation-tests.md).

```yaml
validationTests:
  configMaps: [validation-tests]
```

### Metrics and Traces

See [Metrics](../METRICS.md#metrics-configuration) and [Traces](../tracing.md#configuration).

## Policies and Files

The pipeline reads two kinds of policies as custom resources, and four kinds of configuration as YAML files:

| Kind | Form | Read by | Guide |
| --- | --- | --- | --- |
| `PipelinePolicy` | Custom resource | apiserver, controller-manager | [PipelinePolicy](pipeline-policy.md) |
| `LifecyclePolicy` | Custom resource | apiserver, controller-manager | [Lifecycle](lifecycle.md), [Preflight](preflight.md) |
| `ValidationTest` | YAML file in a ConfigMap | apiserver, controller-manager | [ValidationTest](validation-tests.md) |
| `DeviceConfiguration` | YAML file, from `nodeAgent.deviceKinds` | node-agent, controller-manager | [Node-agent](node-agent.md) |
| `ReadinessConfiguration` | YAML file, from `controllerManager.lifecycle.readinessCriteria` | controller-manager | [Lifecycle](lifecycle.md) |
| `OverrideConfiguration` | YAML file, from `apiserver.overrideRules` | apiserver | [Apiserver](apiserver.md#override-rules) |

Each process reads its policies and files once, at its start. A bad rule or a bad file stops the start. After a change
of a policy or of a test, restart the apiserver and the controller-manager:

```bash
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
```

No component writes a status into a policy.

## Component Configuration

- [Apiserver](apiserver.md): the incident gRPC API, the rate limits, the override rules, the history and the audit.
- [Authentication](authentication.md): the tokens, the `Role`s and the `NetworkPolicy` of the callers.
- [Controller-manager](controller-manager.md): the controllers, their clients and the leader election.
- [PipelinePolicy](pipeline-policy.md): the rules of the stages.
- [Quarantine](quarantine.md): the quarantine section and the circuit breakers.
- [Drain](drainer.md): the drain section, the pod policies and the device kinds.
- [Remediation](remediation.md): the remediation and revalidation sections, the cool-down and the action priority.
- [Lifecycle](lifecycle.md): the `LifecyclePolicy`, the new nodes and the readiness criteria.
- [ValidationTest](validation-tests.md): the files of the tests.
- [Preflight](preflight.md): the `Preflight` rules, the gangs and the webhook.
- [Node-agent](node-agent.md): the device kinds and the incident relay.
- [MongoDB Store](mongodb-store.md): the MongoDB mode.
- [PostgreSQL Store](postgresql-store.md): the PostgreSQL mode.

For the log collection, see [Log Collection](../log-collection.md#configuration). For the incident controller, see
[Incident Controller](../incident-controller.md#configuration).
