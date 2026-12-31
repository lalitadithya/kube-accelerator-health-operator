# Documentation

This documentation helps you understand, configure and operate the accelerator health pipeline: a common health and
remediation pipeline for accelerators in Kubernetes.

## Documentation Structure

### [OVERVIEW.md](OVERVIEW.md): Start Here

**Read this first**. It is a 5-minute read for each reader. It tells what the pipeline is, the problems that it solves,
and how it works.

### [INTEGRATIONS.md](INTEGRATIONS.md): Use the Pipeline

**For platform engineers**. It is a 10-minute read. It shows how your schedulers, monitors and repair systems work with
the pipeline: the quarantine marks, the `Incident`s and their metrics, the plugins and the drain modes.

### [DATA_FLOW.md](DATA_FLOW.md): Architecture

**For developers and architects**. It is a 15-minute read. It shows how an incident moves from an agent to the
unquarantine of the node. It has sequence diagrams, and the change of the data at each step.

### [METRICS.md](METRICS.md): Observability Reference

**For SREs and monitor teams**. It is a reference. It lists the Prometheus metrics and the alerts of the pipeline.

### [configuration/](configuration/README.md): Configuration

**For operators**. It has the chart values and the flags of each part, and the format of the policies and the files.

## Component Documentation

The parts of the pipeline, in the order of the flow:

- [The apiserver](apiserver.md): the front door, the incident gRPC API, the override rules and the rate limits.
- [The node-agent](node-agent.md): the device annotation of the pods, and the incident relay of each node.
- [Quarantine](quarantine.md): the first stage, which keeps new workloads off a failed node.
- [Circuit Breakers](circuit-breaker.md): the stop of the quarantines when too many nodes fail.
- [Drain](drainer.md): the stage that moves the workloads off the node.
- [Log Collection](log-collection.md): the stage that collects the logs of the node.
- [Remediation](remediation.md): the stage that repairs and tests the node, with the recovery ladder.
- [Incident Controller](incident-controller.md): the TTL of the `Incident`s, and the gauges of the unresolved failures
  and of the state of each node.
- [Validation](validation.md): the tests of the `ValidationRequest`s, and the gate of the new nodes.
- [Preflight](preflight.md): the checks of the pods of a workload before they start.

## Operations

- [Runbooks](runbooks/README.md): the symptoms, the checks and the fix of each alert of the pipeline.
- [Stop the Response](cancelling-breakfix.md): pause an `Incident`, delete it, or keep nodes out of the response.
- [Storage Modes](external-datastore.md): the CRD, history and database modes, and the three setups that the pipeline
  supports.
- [Audit Logs](audit-logging.md): the audit events of the apiserver.
- [Traces](tracing.md): the OpenTelemetry traces of the pipeline.
- [Incident Data Model](incident-data-model.md): the fields of the incident gRPC API and of the `Incident`.

## Extend the Pipeline

- [Write an Agent](agents.md): report the failures of your hardware to the pipeline.
- [Write a Remediation Plugin](remediation-plugin.md): do the recovery actions of the `RemediationRequest`s.
- [Write a Drain Plugin](drain-plugin.md): drain the pods of the `DrainRequest`s.
- [Write a Test Runner](validation-runner.md): run the validation tests that a Job cannot run.
- [Write an Exporter](event-exporter.md): send the failures to a system of your own.

## Examples

The folder [`examples`](../examples) has an example of each custom resource and of each configuration file. The demo of
the [README](../README.md) uses some of them.
