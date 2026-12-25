# Traces

## Overview

The pipeline can send OpenTelemetry traces to a collector of your own. A trace follows one change of an `Incident`:

- The report that changed the `Incident`.
- Each pass of a stage that acts on that version of the `Incident`.
- The objects that the passes create.

### Why Do You Need This?

- **Find a slow step**: a trace shows the work of each pass of each stage, and the time between the passes.
- **Follow a failure**: one trace connects the report of an agent to the reboot request of the plugin.
- **Find the cause of a stop**: a span with an error shows the step that failed.

## How It Works

1. A `Report` call of the incident gRPC API starts a new trace. The trace context of the caller is only a link of the
   span, because the endpoint is public. A caller cannot choose the trace.
2. A write that changes an `Incident` keeps the trace context in the annotation
   `accelerator-health.node.x-k8s.io/traceparent` of the `Incident`.
3. Each pass of a controller continues the trace of the annotation of its object.
4. Each object that a stage creates gets the trace context of its pass in the same annotation. A remediation plugin can
   read it, and continue the trace.
5. A write with no span removes the annotation.

The context uses the W3C format, with no baggage from the gRPC callers.

### Sampling

| Root | Sample rate |
| --- | --- |
| A `Report` call | At the rate `samplingRatePerMillion`. |
| A write that changes an `Incident` | Always. |
| The end of a batch of new nodes | Always. |
| A pass with no trace context | At the rate `samplingRatePerMillion`. |
| A pass after the end of its stage, with no change of its object | Its own trace, with a link to the change. It records only when the change records. |

The spans of the Kubernetes API calls and of the storage calls record only under a sampled parent.

## Architecture

```mermaid
flowchart LR
  AG[Agent] -->|Report| AS[apiserver]
  AS -->|traceparent annotation| INC[(Incident)]
  INC --> Q[quarantine pass]
  INC --> D[drainer pass]
  INC --> R[remediation pass]
  R -->|traceparent annotation| RR[RemediationRequest]
  RR --> RP[Remediation plugin]
  AS -.->|OTLP| COL[Collector]
  Q -.->|OTLP| COL
  D -.->|OTLP| COL
  R -.->|OTLP| COL
```

## What You Can Track

### Services

| Service | Spans |
| --- | --- |
| `accelerator-health-apiserver` | The gRPC calls, the writes of the `Incident`s, the preflight webhook, and the storage calls. |
| `accelerator-health-controller-manager` | The passes of the controllers, with a span for each step. |

The node-agent records no span. It passes the trace context of a caller to the apiserver.

### Spans of a Pass

Each pass has a span for each of its steps. The name of a span starts with the name of the controller:

| Span | Step |
| --- | --- |
| `<controller>.preconditions` | The checks before the pass starts. |
| `<controller>.decide` | The evaluation of the policy, or the plan. |
| `<controller>.persist_decision` | The write of a new decision. |
| `<controller>.execute` | The action of the pass, such as the patch of the `Node`. |
| `<controller>.persist_condition` | The write of the condition. |

The incident controller has the steps `remove_conditions`, `delete_expired`, `resolve`, `escalate`,
`sync_conditions` and `sync_state`. The remediation also has a span for each step of a ladder: `remediation.remediate`,
`remediation.cool_off`, `remediation.validate` and `remediation.escalate`. The drain has a span `drainer.drain` for
each action.

The attribute `accelerator_health.node.name` names the node of a span. An error of a step marks its span.

A span covers the work of one pass, often some milliseconds. A stage that waits, for a plugin or for an agent, waits
between two passes, and no span covers the wait. Thus a slow repair shows no long span.

### Trace Context of the Objects

These objects get the annotation `accelerator-health.node.x-k8s.io/traceparent`:

- The `Incident`, for its last change.
- Each object that a stage creates, for the pass that created it.
- The `ValidationRequest` of each batch of new nodes.

## Configuration

Turn the traces on in the chart:

```yaml
tracing:
  enabled: true
  endpoint: jaeger-collector.monitoring.svc:4317
  samplingRatePerMillion: 10000
```

| Value | Description |
| --- | --- |
| `tracing.enabled` | Send the traces. |
| `tracing.endpoint` | The OTLP gRPC endpoint of the collector, as `host:port`. The traces go with no TLS. |
| `tracing.samplingRatePerMillion` | The roots in one million that start a trace: the `Report` calls, and the passes with no trace context. |

The chart writes a `TracingConfiguration` of `apiserver.config.k8s.io/v1` to the ConfigMap `tracing`. The apiserver and
the controller-manager read it with the flag `--tracing-config-file`:

```yaml
apiVersion: apiserver.config.k8s.io/v1
kind: TracingConfiguration
endpoint: jaeger-collector.monitoring.svc:4317
samplingRatePerMillion: 10000
```

With no `TracingConfiguration`, a process records no span.

### Prerequisites

- An OpenTelemetry collector that accepts OTLP over gRPC, such as Jaeger or the OpenTelemetry Collector.
- A `NetworkPolicy` that lets the pods of the release send to the collector, when your cluster limits the egress.

## Use the Traces

### Find a Trace

Search the traces by the attribute `accelerator_health.node.name` and the node name. The span `incidentservice.write`
records the change of an `Incident`.

### Example: a Slow Remediation

1. Find the trace of the `Incident` of the node.
2. Compare the start times of the passes: the drain, the log collection and the remediation. A long gap between two
   passes shows a wait.
3. To measure a wait, compare the times of the conditions. The `lastTransitionTime` of `Accepted` and `Succeeded` of
   the `RemediationRequest` show the time of the plugin. The span `incidentservice.write` of the report that resolved
   the impact shows the time of the agent.

### Example: Why Did the Node Not Return to Service?

1. Find the last pass of the quarantine stage for the node.
2. Read the span `quarantine.execute`, and the condition `Quarantined` of the `Incident`.
3. The message `Holding the node: the remediation failed` shows a failed remediation. Read the condition `Remediated`.

## Troubleshooting

- **No traces**: check that `tracing.enabled` is `true`, and that the pods can reach the endpoint.
- **Few traces**: raise `samplingRatePerMillion`. The traces always record the writes that change an `Incident`.
- **A broken trace**: a plugin that does not read the annotation starts a trace of its own.
