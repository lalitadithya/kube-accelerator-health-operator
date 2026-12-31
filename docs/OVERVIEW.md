# Overview

## What It Is

The accelerator health pipeline is a common health and remediation pipeline for accelerators in Kubernetes. Health
checks find the failures of nodes and accelerators. The pipeline then acts on these failures in steps. It cordons the
node, moves the workloads and collects the logs. Then it asks a plugin to repair the node or the device. After the
repair, it tests the node, and returns the node to service.

The pipeline is vendor neutral. The core knows no GPU and no cloud provider. Your health checks find the failures. Your
plugins do the work of a vendor or of a data center, such as a reboot or a reset.

The pipeline ports the vendor-neutral parts of [NVSentinel](https://github.com/NVIDIA/NVSentinel), the GPU fault
detection and remediation system of NVIDIA. It does the vendor-specific parts of NVSentinel through plugins.

> [!CAUTION]
> Do not use this prototype in production. AI tools generated the code and the documentation of this prototype.

## The Problem

A failed accelerator in a large cluster costs time and money. One bad GPU can corrupt the results of a training job.
It can stop a distributed job that ran for days. It can keep hundreds of other GPUs idle while an operator finds the
cause. Monitors can find the failure, but they do not repair it. Between the alert and the repair, the cluster loses
GPU hours, and operators get pages.

The pipeline closes this gap. It quarantines, drains, repairs and tests the node with no operator. Each step records its
progress in the Kubernetes API, so you can see and audit each action.

## How It Works

The pipeline has three binaries and your plugins. The binaries come in one image and one Helm chart.

**Agents** find failures, and report them as incidents:

- An agent is a health check of your own: a DaemonSet, a monitor or a test.
- An agent sends its incidents to the incident gRPC API of the apiserver.
- An agent sends the token of its service account. The token gives its name and its node.
- See [Write an Agent](agents.md).

The **apiserver** is the front door of the pipeline:

- It authenticates and authorizes each call, checks each incident, and applies the rate limits.
- It writes the incidents of each node into the `Incident` of that node.
- It serves the preflight webhook, which adds checks to the pods of workloads.
- With MongoDB or PostgreSQL, it serves the IncidentReports from the database. In the database mode, it also serves
  the Incidents.
- See [The apiserver](apiserver.md).

The **node-agent** runs on each node:

- It writes the devices of each pod into an annotation of the pod. A partial drain reads this annotation.
- It relays the incidents of the checks of its node from a unix socket to the apiserver.
- See [The node-agent](node-agent.md).

The **controller-manager** runs the controllers. Each controller owns one step:

- The [quarantine](quarantine.md) stage cordons, taints or labels the node.
- The [drain](drainer.md) stage moves the workloads off the node.
- The [log collection](log-collection.md) stage collects the logs of the node in a pod.
- The [remediation](remediation.md) stage asks a plugin to repair the node or the device, and then tests it.
- The [incident controller](incident-controller.md) deletes old Incidents, and resolves the impacts with tests. Its
  gauges show the open failures and the state of each node.
- The [validation](validation.md) controller runs the tests. The [newnode](validation.md#new-nodes) and newnodegate
  controllers hold new nodes until their tests pass.
- The [preflight](preflight.md) controller coordinates the checks of the gangs of a workload.
- The incidentreport controller deletes each IncidentReport of custom resources one hour after its creation. The chart
  runs it only when the history keeps its reports as custom resources.

**Plugins** do the vendor-specific work:

- A [remediation plugin](remediation-plugin.md) does the recovery action of a `RemediationRequest`.
- A [drain plugin](drain-plugin.md) moves the pods of a `DrainRequest`.
- A [test runner](validation-runner.md) runs a test of a `ValidationTest`.
- An [exporter](event-exporter.md) sends the incidents to a system of your own.

The `PipelinePolicy` tells each stage what to do. A rule of a policy matches an entry of an `Incident` and the node.
Each stage takes its policy from the top rule that matches and has a policy for the stage. See
[PipelinePolicy Configuration](configuration/pipeline-policy.md).

## The Recovery Ladder

An agent suggests the recovery of each incident as a recovery ladder: a list of recovery steps, the preferred step
first. A step has a scope and an action, such as `COMPONENT_RESET` of a device, or `REBOOT` of the node.

The remediation stage runs the steps of the ladder in order. After each step, it waits for the end of the failure, and
then tests the entity. When a step fails, it does the next step. A step on the node in the ladder of a device moves the
failure to the node. See [Remediation](remediation.md).

## Storage

The pipeline has three storage modes for the Incidents and the IncidentReports:

| Mode | Storage | Use |
| --- | --- | --- |
| CRD | Custom resources in etcd. | The default. Small and medium clusters. |
| MongoDB | A MongoDB 8.0 or later replica set of your own. | Large clusters. |
| PostgreSQL | A PostgreSQL 14 or later server of your own. | Large clusters. |

The other resources, such as the policies and the requests, are always custom resources. See
[Storage Modes](external-datastore.md).

## Getting Started

To try the pipeline on your computer, with no GPUs, run the demo of the [README](../README.md).

To install the pipeline in a cluster of Kubernetes 1.34 or later, do these steps:

1. Build the image from the `Dockerfile`, and push it to your registry.
2. Make the namespace of the release, with the Pod Security level `privileged`.
3. Make a TLS certificate for the DNS names of the Service `apiserver` in the namespace of the release.
4. Put the certificate and its key in a Secret of type `kubernetes.io/tls`.
5. Install the chart with the image, the Secret and the CA of the certificate.

```bash
docker build -t registry.example.com/kube-accelerator-health-operator:dev .
docker push registry.example.com/kube-accelerator-health-operator:dev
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

The default values run the apiserver and the controller-manager on the control plane node. Set the node selectors and
the tolerations of your cluster: see [Configuration](configuration/README.md#node-scheduling). To remove the pipeline,
see [Uninstall the Chart](configuration/README.md#uninstall-the-chart).

With no `PipelinePolicy`, no rule selects an entry, so the apiserver keeps no impact in an `Incident`. The history,
when you turn it on, keeps each report. Add the stages one at a time, as your trust in the pipeline grows. For example,
start with a rule that has only a quarantine policy. See [Configuration](configuration/README.md).

## Security

- The incident gRPC API serves TLS only. Each caller sends the token of a service account for a fixed audience.
- The apiserver checks each token with a `TokenReview`, and each call with `SubjectAccessReview`s.
- Three `Role`s of the chart give the rights to report: see [Authentication](configuration/authentication.md).
- A `NetworkPolicy` lets the pods of the namespace of the release get calls only from this namespace. Each source can
  call the secure port of the apiserver.
- The apiserver writes an audit event for each call: see [Audit Logs](audit-logging.md).
- A `ValidatingAdmissionPolicy` lets the node-agent change only the device annotation of the pods of its node. The
  node-agent reads no pod from the API server. Two risks of the node-agent stay: see
  [Accepted Risks](configuration/node-agent.md#accepted-risks).
- When the `Incident`s are custom resources, the webhook of the apiserver checks their writes. It is off by default:
  turn on `apiserver.incidentWebhook.enabled` in production. See
  [The Webhook of the Custom Resources](apiserver.md#the-webhook-of-the-custom-resources).

## Known Limits

The prototype has these limits. They are not promises of later work.

- The core does not support node groups. An incident or a recovery step with the scope `NODE_GROUP` fails.
- The validation controller tests the whole node for a device target. A device validation tests all of the devices.
- The core runs only the `NewNode` and `Preflight` rules of a `LifecyclePolicy`. It runs no `Periodic` or `Postflight`
  rule.
- The validation controller calls no test plugin. A `ValidationTest` with `plugin` fails.
- The validation controller does not publish or localize the failures of a `ValidationRequest`.
- When the `Incident`s are custom resources and the webhook is off, the default, RBAC alone protects their impacts.
- A watch of the IncidentReports in a database needs the `resourceVersion` of a recent list: the events of 5 minutes
  in PostgreSQL, the last 1024 revisions in MongoDB. A watch with no `resourceVersion` gets
  `400 BadRequest`. `kubectl get --watch` works, because it lists first.
- The drain mode `EvictionRequest` stops the start.
- No component writes a status into a `PipelinePolicy` or a `LifecyclePolicy`.
- An `Incident` holds at most 8 impacts, and keeps them until its delete. A ninth impact gets `FAILED_PRECONDITION`.
- In the CRD mode, the history keeps each `IncidentReport` for about one hour. No flag changes this time.
- The apiserver reads the policies, the tests and the override rules only at its start. The controller-manager reads
  the policies and the tests only at its start.

## Learn More

- [Data Flow](DATA_FLOW.md) shows how an incident moves through the pipeline.
- [Integrations](INTEGRATIONS.md) shows how your systems read and extend the pipeline.
- [Metrics](METRICS.md) lists the Prometheus metrics.
- [Configuration](configuration/README.md) lists the flags and the chart values of each part.
