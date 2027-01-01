# Incident Data Model Reference

This document describes the data that an agent sends, and the objects that the pipeline makes from it.

## Where the Model Lives

| Part | File |
| --- | --- |
| The incident gRPC API | [`proto/v1/incident.proto`](../proto/v1/incident.proto) |
| The `Incident` resource | [`api/v1alpha1/incident_types.go`](../api/v1alpha1/incident_types.go) |
| The `IncidentReport` resource | [`api/v1alpha1/incidentreport_types.go`](../api/v1alpha1/incidentreport_types.go) |
| The examples | [`examples/incident.yaml`](../examples/incident.yaml), [`examples/incidentreport.yaml`](../examples/incidentreport.yaml) |

The API group of the custom resources is `accelerator-health.node.x-k8s.io`, version `v1alpha1`. The apiserver serves
the resources of its database in the group `api.accelerator-health.node.x-k8s.io`. These are the IncidentReports in
the history mode, and also the Incidents in the database mode.

## Core Message: Incident

An agent sends its incidents in one `Report` call. A call holds the incidents of the agent on its node:

```protobuf
message Incidents {
  uint32 version = 1;
  repeated Incident incidents = 2;
}

message Incident {
  string reason = 1;
  repeated Impact impact = 2;
  IncidentStatus status = 3;
  repeated RemediationStep remediation_ladder = 4;
  map<string, google.protobuf.Any> measurements = 5;
  repeated string validation_tests = 6;
  bool dry_run = 7;
}
```

The call has no field for the node or the agent:

- The agent is the service account of the token of the call, as `namespace/name`.
- The node is the node of the pod of the token.
- A caller with the `Role` `admin-incidents-all` can name another node in the gRPC metadata key
  `accelerator-health-node`.

## Field Reference

| Field | Type | Description |
| --- | --- | --- |
| `reason` | string | The reason of the incident in PascalCase, with 32 characters or less, such as `GpuXidError`. |
| `impact` | list | The entities of the incident: from 1 to 10. Each entity gets the status and the ladder of the incident. |
| `status` | enum | `CRITICAL`, `WARNING`, `INFO` or `RESOLVED`. `INCIDENT_STATUS_UNKNOWN` refuses the call. |
| `remediation_ladder` | list | The recovery steps that the agent suggests, the preferred step first: at most 16. |
| `measurements` | map | The measurements of the agent, such as an error code: at most 32. |
| `validation_tests` | list | The names of the `ValidationTest`s whose pass resolves the incident: at most 16. |
| `dry_run` | bool | True: only the history keeps the incident. The pipeline does not act on it. |

In JSON, the fields have the names of protobuf: `remediationLadder`, `suggestedAction`, `componentKind`,
`validationTests` and `dryRun`.

## IncidentStatus Enum

| Value | Description | What the pipeline does |
| --- | --- | --- |
| `CRITICAL` | A failure. | Adds the impact, unresolved, to a `Failed` entry. |
| `WARNING` | A degradation. | Adds the impact, unresolved, to a `Degraded` entry. |
| `RESOLVED` | Resolves a failure or a degradation. | Names the entities of the reason whose impacts resolve. Each unresolved impact of the reason that the call does not list in a `CRITICAL` or `WARNING` incident resolves. |
| `INFO` | An information. | Keeps the report in the history only. |

A `CRITICAL` or `WARNING` incident needs a recovery step with an action. For an incident that needs no remediation, send
`INFO`, or turn the remediation off in the `PipelinePolicy`.

## Impact (Impacted Entities)

```protobuf
message Impact {
  ScopeType scope = 1;
  string component_kind = 2;
  oneof identifier {
    string id = 3;
    string name = 4;
    string label = 5;
  }
}
```

| Scope | `component_kind` | Identifier | Example |
| --- | --- | --- | --- |
| `NODE` | `node` | `name`: the node of the call. | `{"scope":"NODE","componentKind":"node","name":"gpu-node-17"}` |
| `DEVICE` | A device kind in lowercase letters, such as `gpu`. | `id` or `name` of the device. | `{"scope":"DEVICE","componentKind":"gpu","id":"GPU-0"}` |
| `NODE_GROUP` | Not implemented. | Not implemented. | The API refuses it with `UNIMPLEMENTED`. |

Rules of an impact:

- Use a device kind of the `DeviceConfiguration`. Else a partial drain of the device fails.
- A device ID or name has only letters, digits, `.`, `_`, `:`, `-` and `/`, and no `..`.
- GPU UUIDs, MIG IDs and PCI addresses have this form.
- A `label` refuses the call. Name a device by its ID or its name, and the node by its name.
- In one call, a reason names each entity once, and has at most one incident for each status.

## RemediationStep (Recovery Ladder)

```protobuf
message RemediationStep {
  ScopeType scope = 1;           // the entity that the step acts on: DEVICE or NODE
  string suggested_action = 2;   // such as COMPONENT_RESET, REBOOT, RESTART_BM, REPLACE_VM or CONTACT_SUPPORT
}
```

The pipeline gives each action to a remediation plugin as is. Your plugins decide which actions they support. The chart
orders the common actions in `controllerManager.remediation.actionPriority`.

The ladder of an impact cannot change. A call that sends another ladder for a stored impact gets `FAILED_PRECONDITION`.
This rule holds also after the impact resolves, until the incident controller deletes the `Incident`.

## Measurements

A measurement is a `google.protobuf.Any` of a well-known type of protobuf, such as `google.protobuf.Int64Value` or
`google.protobuf.StringValue`:

- The apiserver refuses a measurement of an unknown type, or with bad data.
- The key of a measurement has at most 64 bytes.
- Before the conversion to JSON, the type URL and the value of one measurement have at most 4,096 bytes.
- The JSON of one measurement has at most 1,024 bytes.
- An override rule reads a measurement as JSON, such as `report.measurements.xid.value == '109'`.

## Validation Tests

An agent sets `validation_tests` only when it cannot judge the health of the entity itself. Such an incident is a
one-off:

- The agent sends it once. In its later calls of the reason, it leaves the entity out: the impact stays unresolved.
- The agent sends no `RESOLVED` for the entity. The apiserver refuses a call with a `RESOLVED` that names the entity of
  an unresolved impact with tests.
- After the remediation, the tests run with the tests of the policy. Their pass resolves the impact.

## The Incident Resource

The apiserver writes one `Incident` for each node, with the name of the node. The `Node` owns its `Incident`, so the
garbage collector deletes the `Incident` of a deleted node.

### Spec

| Field | Description |
| --- | --- |
| `spec.nodeMeta` | The name and the UID of the `Node`. The apiserver sets it when it creates the `Incident`. |
| `spec.responsePaused` | True while the stages stop their response. Only a user changes it. |
| `spec.incidents` | The entries: one for each type. |
| `spec.incidents[].type` | `DeviceFailed`, `DeviceDegraded`, `NodeFailed` or `NodeDegraded`. |
| `spec.incidents[].selector` | The node of a node entry, as kind `Node` and the node name. A device entry has none. |
| `spec.incidents[].impact` | The impacts: one for each entity, reason and agent. The list only grows. |

Each impact has these fields:

| Field | Description |
| --- | --- |
| `entity` | The device as `kind/match`, such as `gpu/GPU-0`, in a device entry. It is empty in a node entry. |
| `reason` | The reason of the incident. |
| `agent` | The service account of the agent, as `namespace/name`, or `incident-controller` in a copy of the incident controller. |
| `recoveryLadder` | The recovery steps of the agent, with `scope` and `action`. They cannot change. |
| `resolved` | True when the impact is resolved. False again when the impact is unresolved again. |
| `revision` | 1 for the first unresolved impact. It grows by one each time the impact is unresolved again after it resolved. Only the apiserver changes it. |
| `validationTests` | The tests of the agent. Their pass resolves the impact. |

An `Incident` holds at most 8 impacts, apart from the copies of the incident controller.

### Entry Types

The status of the incident and the first recovery step give the type of an entry:

| Impact | `CRITICAL` | `WARNING` |
| --- | --- | --- |
| A device whose first recovery step acts on the device, or with no ladder | `DeviceFailed` | `DeviceDegraded` |
| The node, or a device whose first recovery step acts on the node | `NodeFailed` | `NodeDegraded` |

The stages act on one entry at a time. They select the first unresolved entry in this order: `NodeFailed`,
`NodeDegraded`, `DeviceFailed`, `DeviceDegraded`. A `Failed` entry wins over a `Degraded` entry of the same scope.

### Status

Each stage writes one status and one condition:

| Status | Condition | Stage |
| --- | --- | --- |
| `status.quarantine` | `Quarantined` | Quarantine |
| `status.drain` | `Drained` | Drain |
| `status.logCollection` | `LogCollected` | Log collection |
| `status.remediation` | `Remediated` | Remediation and validation |

`kubectl get incidents` shows the reason of each condition in a column of the same name. It also shows the columns
`Paused` and `Age`, in each storage mode.

Each status keeps the plan of the stage, and in `rule` the name of the rule of the plan. The
[circuit breaker](circuit-breaker.md) of this rule pauses the stage. The breaker of the rule of the quarantine also
counts the quarantine.

The reasons of the conditions:

| Reason | Status | Description |
| --- | --- | --- |
| `Succeeded` | `True` | The stage completed its work. |
| `Started` | `False` | The stage stored a new plan, and starts its first request at the next reconcile. `Remediated` only. |
| `InProgress` | `False` | The work of the stage runs, or the stage tries again after an error. |
| `Failed` | `False` | The work of the stage cannot complete. `Drained` and `Remediated` only. |
| `Unquarantined` | `False` | The quarantine stage unquarantined the node. `Quarantined` only. |

A condition has the generation of the stored plan of its stage: the generation of the `Incident` that the plan
reports. A stage starts only when the condition of the stage before it has the generation of the `Incident`. A stage
plans again at a new generation, or when it has no stored plan.

The statuses of the quarantine, the drain and the remediation also hold the requests of the stage. A request has the
revision of its impact. The plan of the remediation lists each entity with its merged recovery ladder, its tests and
its revision.

The revision of a plan is the sum of the revisions of its impacts: of the entity in the remediation, of the entry in
the drain and the log collection. The names of the requests and the pods of a plan hold the revision. Thus a repeated
failure gets new work.

## The IncidentReport Resource

With the history on, the apiserver creates one `IncidentReport` for each incident of each call. It also creates one for
`INFO` and for dry runs. A report is the incident as the agent sent it, after the override rules:

| Field | Description |
| --- | --- |
| `metadata.name` | A new UUIDv7, which sorts by time, also for a report that the agent sends again. |
| `metadata.annotations` | `accelerator-health.node.x-k8s.io/override-rule`: the override rule that changed the incident. |
| `spec.node` | The node of the call. |
| `spec.agent` | The agent of the call, as `namespace/name`. |
| `spec.reason`, `spec.status` | The reason and the status. |
| `spec.impacts` | The entities, with `scope`, `componentKind`, and `id` or `name`. |
| `spec.recoveryLadder` | The recovery steps, with `scope` and `action`. |
| `spec.measurements` | The measurements, as the JSON form of a `google.protobuf.Any`. |
| `spec.validationTests` | The names of the tests. |
| `spec.dryRun` | True for a dry run. |

A report does not change after its create. It has no owner, so it stays after the delete of its `Incident`. In a
database, the storage deletes the reports after the retention. The incidentreport controller deletes each report of
custom resources one hour after its creation. See [The apiserver](apiserver.md#retention).

## Limits

| Limit | Value |
| --- | --- |
| Incidents in a call | 10 |
| Impacts in an incident | 10 |
| Impacts in an `Incident`, apart from copies | 8 |
| Characters of a reason | 32 |
| Steps of a recovery ladder | 16 |
| Validation tests of an incident | 16 |
| Measurements of an incident | 32 |
| Bytes of the JSON of a measurement | 1,024 |
| Characters of a device ID or name | 253 |
| Characters of a component kind or an action | 64 |

## Examples

### A Failure of a GPU

The ladder resets the GPU first. When the reset does not help, the node reboots:

```json
{
  "reason": "GpuXidError",
  "status": "CRITICAL",
  "impact": [{"scope": "DEVICE", "componentKind": "gpu", "id": "GPU-0"}],
  "remediationLadder": [
    {"scope": "DEVICE", "suggestedAction": "COMPONENT_RESET"},
    {"scope": "NODE", "suggestedAction": "REBOOT"}
  ]
}
```

### The Resolve of the Impact

Send the same reason and impact with the status `RESOLVED`, and with no ladder. In the same call, list the other
entities of the reason that still fail, in a `CRITICAL` or `WARNING` incident. The impact of each entity that the call
does not list in such an incident resolves.

```json
{
  "reason": "GpuXidError",
  "status": "RESOLVED",
  "impact": [{"scope": "DEVICE", "componentKind": "gpu", "id": "GPU-0"}]
}
```

### A Failure that a Test Resolves

The agent cannot tell when the impact of the node can resolve, so it names a test:

```json
{
  "reason": "NodeHangDetected",
  "status": "CRITICAL",
  "impact": [{"scope": "NODE", "componentKind": "node", "name": "gpu-node-17"}],
  "remediationLadder": [{"scope": "NODE", "suggestedAction": "REBOOT"}],
  "validationTests": ["dcgm-diag-test"]
}
```

### An Information

```json
{
  "reason": "GpuTemperatureHigh",
  "status": "INFO",
  "impact": [{"scope": "DEVICE", "componentKind": "gpu", "id": "GPU-0"}]
}
```

## Related Documentation

- [Write an Agent](agents.md) shows how to send these messages.
- [Data Flow](DATA_FLOW.md) shows how the pipeline uses them.
