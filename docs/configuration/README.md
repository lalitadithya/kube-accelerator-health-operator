# Configuration

This section has the configuration guides for the operators of the pipeline. The Helm chart
[`deploy/kube-accelerator-health-operator`](../../deploy/kube-accelerator-health-operator) installs the three binaries.
Its [`values.yaml`](../../deploy/kube-accelerator-health-operator/values.yaml) has a comment for each value.

## Install the Chart

The chart needs Kubernetes 1.34 or later, and three PEM files of the certificate of the apiserver:

- `tls.crt`: the certificate of the Service `apiserver`.
- `tls.key`: the key of the certificate.
- `ca.crt`: the CA of the certificate.

The namespace of the release needs the Pod Security level `privileged`. The node-agent, the apiserver and the default
log collector pod mount `hostPath` folders. The init container of the apiserver runs as root.

```bash
kubectl create namespace kube-accelerator-health-operator
kubectl label namespace kube-accelerator-health-operator pod-security.kubernetes.io/enforce=privileged
kubectl -n kube-accelerator-health-operator create secret tls apiserver-tls --cert=tls.crt --key=tls.key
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

> [!WARNING]
> `helm uninstall` deletes the CRDs of the `Incident`s and the `IncidentReport`s that are custom resources. Thus it
> deletes each `Incident` and each report of the history there. The resources of a database stay in the database. See
> [The Data That Stays](#the-data-that-stays).

Do these steps in this order.

### 1. Stop the Gate of the New Nodes

After the uninstall, no controller removes the gate taint of the new nodes, so a new node with the gate taint takes no
pods. The chart value `controllerManager.newNode.gateTaint` names the gate taint. For each pool of nodes that
gets this taint at its registration, do these steps:

1. Find the nodes with the gate taint:

   ```bash
   kubectl get nodes -o json | jq -r '.items[] | select(any(.spec.taints[]?; .key == "<key of the gate taint>")) | .metadata.name'
   ```

2. Let the validation of these nodes end, or give it to another system. A node with `NewNodeValidated` `False` keeps
   the taint: test it, and then remove the taint by hand.
3. Remove the gate taint from the registration taints of the pool, such as `--register-with-taints` of the kubelet.

### 2. Record the Quarantines

The delete of an `Incident` leaves the quarantine of its node: the cordon, the taints and the labels of its plan.
Record the plan of each node that the quarantine stage did not release:

```bash
kubectl get incidents -o json | jq '[.items[] | select(.status.quarantine.plan) | select(any(.status.conditions[]?; .type == "Quarantined" and .reason == "Unquarantined") | not) | {node: .metadata.name, plan: .status.quarantine.plan}]' > quarantine-plans.json
```

### 3. Delete the Incidents and Uninstall the Release

With a Node write on, the incident controller keeps a finalizer on each `Incident` while the `Node` has its conditions
or its state label. Thus delete the `Incident`s while the controller-manager runs, and wait until they are gone:

```bash
kubectl delete incidents --all
kubectl wait --for=delete incidents --all --timeout=5m
kubectl get incidents
```

A report can create an `Incident` after the delete, and then `kubectl get incidents` lists it. Record its plan with the
command of step 2 in the file `quarantine-plans-2.json`, and delete it. When no `Incident` stays, uninstall the
release:

```bash
helm uninstall kube-accelerator-health-operator --namespace kube-accelerator-health-operator
```

When the controller-manager stops first, the `Incident`s keep their finalizer. When they are custom resources, their
CRD then stays in the state `Terminating`. To end it, remove the finalizer of each `Incident` that stays. Then
remove the conditions and the label from the `Node`s yourself:

```bash
kubectl get incidents -o name | xargs -r -n 1 kubectl patch --type merge -p '{"metadata":{"finalizers":null}}'
```

### 4. Remove the Marks of the Quarantines

Print the commands that remove the marks of the recorded plans:

```bash
jq -r '.[] | .node as $node | .plan | (.taints[]? | "kubectl taint node \($node) \(.key):\(.effect)-"), (.labels[]? | "kubectl label node \($node) \(.key)-"), (select(.cordon) | "kubectl uncordon \($node)")' quarantine-plans*.json
```

Run only the commands of the marks that no longer apply. Keep the marks of a node with a failure until you repair the
node. A plan with no `cordon` did not cordon its node. Keep the cordon of such a node, such as the cordon of a
maintenance.

### The Data That Stays

Helm keeps the CRDs of the folder `crds` of the chart, such as the CRD of the `PipelinePolicy`s.

With a database, the data of the apiserver stays. A new install on the same database reads the old `Incident`s and
reports again. To remove the data, check the name and the content first. Then remove only the data of the apiserver:

- With MongoDB, the collections `incidents_meta`, `incidents_objects`, `incidentreports_meta` and
  `incidentreports_objects` stay in the database of `apiserver.mongodb.database`, by default `accelerator-health`:

  ```javascript
  const database = db.getSiblingDB("accelerator-health")
  database.getCollectionNames()
  ["incidents_meta", "incidents_objects", "incidentreports_meta", "incidentreports_objects"].forEach(name => database.getCollection(name).drop())
  ```

- With PostgreSQL, the tables of the `incidents` and the `incidentreports` stay in the schema of
  `apiserver.postgresql.schema`, by default `accelerator_health`. Drop the schema only when the list has only these
  tables: their names start with `incidents_` or `incidentreports_`.

  ```sql
  SELECT table_name FROM information_schema.tables WHERE table_schema = 'accelerator_health' ORDER BY table_name;
  DROP SCHEMA accelerator_health CASCADE;
  ```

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
| `ReadinessConfiguration` | YAML file, from `controllerManager.newNode.readinessCriteria` | controller-manager | [Lifecycle](lifecycle.md) |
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
- [Quarantine](quarantine.md): the quarantine section and the circuit breaker of a rule.
- [Drain](drainer.md): the drain section, the pod policies and the device kinds.
- [Remediation](remediation.md): the remediation and revalidation sections, the cool-down and the action priority.
- [Lifecycle](lifecycle.md): the `LifecyclePolicy`, the new nodes and the readiness criteria.
- [ValidationTest](validation-tests.md): the files of the tests.
- [Preflight](preflight.md): the `Preflight` rules, the gangs and the webhook.
- [Node-agent](node-agent.md): the device kinds and the incident relay.
- [MongoDB Store](mongodb-store.md): MongoDB as the database of the apiserver.
- [PostgreSQL Store](postgresql-store.md): PostgreSQL as the database of the apiserver.

For the log collection, see [Log Collection](../log-collection.md#configuration). For the incident controller, see
[Incident Controller](../incident-controller.md#configuration).
