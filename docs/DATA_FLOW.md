# Data Flow

This document shows how data moves through the pipeline: from the report of a failure to the unquarantine of the node.

## Overview

The pipeline is level triggered. Each controller reads the `Incident` of a node, and makes the cluster match it:

1. **Agents** find failures, and send `Incident` messages to the incident gRPC API.
2. **The apiserver** checks each call, and merges its incidents into the `Incident` of the node.
3. **The stages** read the `Incident`, act on the node, and write their progress to its status.
4. **The Kubernetes API** does each action: the cordon, the evictions, and the requests to the plugins.

Data moves in one direction: from the `Incident` to the cluster. A stage never reads the status of another stage. It
reads only the spec of the `Incident` and the conditions of the other stages.

```mermaid
graph TB
    subgraph "Detection"
        AG[Agents]
        CK[Preflight checks]
    end

    subgraph "Front door"
        NA[node-agent relay]
        AS[apiserver<br/>incident gRPC API]
        INC[(Incident<br/>of each node)]
    end

    subgraph "Stages"
        Q[Quarantine]
        D[Drain]
        L[Log collection]
        R[Remediation]
        IC[Incident controller]
    end

    subgraph "Plugins"
        RP[Remediation plugin]
        DP[Drain plugin]
    end

    AG -->|Report over TLS| AS
    CK -->|unix socket| NA
    NA -->|Report over TLS| AS
    AS -->|merge| INC

    INC -.->|watch| Q
    INC -.->|watch| D
    INC -.->|watch| L
    INC -.->|watch| R
    INC -.->|watch| IC

    Q -->|cordon, taint, label| K8S[Kubernetes API]
    D -->|evict, delete| K8S
    D -->|DrainRequest| DP
    L -->|log collector pod| K8S
    R -->|RemediationRequest| RP
    R -->|ValidationRequest| K8S
    IC -->|resolve, copy, delete| INC
```

---

## Core Data Structure: the Incident Message

The `Incident` message of the incident gRPC API is the input of the pipeline. The file
[`proto/v1/incident.proto`](../proto/v1/incident.proto) defines it:

```protobuf
service IncidentServiceV1 {
  rpc Report(Incidents) returns (google.protobuf.Empty);
}

message Incidents {
  uint32 version = 1;
  repeated Incident incidents = 2;
}

message Incident {
  string reason = 1;                                // PascalCase, 32 characters or less
  repeated Impact impact = 2;                       // the impacted entities
  IncidentStatus status = 3;                        // CRITICAL, WARNING, INFO or RESOLVED
  repeated RemediationStep remediation_ladder = 4;  // the recovery ladder, preferred step first
  map<string, google.protobuf.Any> measurements = 5;
  repeated string validation_tests = 6;             // tests that resolve the incident
  bool dry_run = 7;                                 // only the history keeps the incident
}

message Impact {
  ScopeType scope = 1;                              // DEVICE or NODE
  string component_kind = 2;                        // such as gpu, or node for the node
  oneof identifier {
    string id = 3;
    string name = 4;
    string label = 5;
  }
}

message RemediationStep {
  ScopeType scope = 1;
  string suggested_action = 2;                      // such as COMPONENT_RESET or REBOOT
}
```

The call has no node and no agent. The token of the call gives both. See
[Incident Data Model](incident-data-model.md) for each field.

### Example Call: a GPU Failure

This call reports a failure of one GPU. Its ladder resets the GPU first, and then reboots the node:

```json
{
  "version": 1,
  "incidents": [
    {
      "reason": "GpuXidError",
      "status": "CRITICAL",
      "impact": [
        {"scope": "DEVICE", "componentKind": "gpu", "id": "gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71"}
      ],
      "remediationLadder": [
        {"scope": "DEVICE", "suggestedAction": "COMPONENT_RESET"},
        {"scope": "NODE", "suggestedAction": "REBOOT"}
      ],
      "measurements": {
        "xid": {"@type": "type.googleapis.com/google.protobuf.Int64Value", "value": "79"}
      }
    }
  ]
}
```

---

## Component Data Flow

### 1. Agent

**What it captures:**

- A failure, a degradation, or the resolve of one, on a device or on its node.

**What it sends:**

- One `Report` call with the incidents of its entities, over TLS, with the token of its service account.
- A change at once, and all of its state again at a period of 5 minutes or more.

### 2. Node-agent Relay

**What it receives:**

- The calls of the checks of its node on the unix socket `/var/run/accelerator-health/incident-service.sock`.

**What it does:**

1. Refuses a call whose metadata names another node.
2. Sets the status of each incident to `INFO`, unless you turn this off.
3. Calls the apiserver with the token of the node-agent pod.

### 3. Apiserver

**What it receives:**

- The `Report` calls of the agents and of the node-agents.

**What it does:**

1. Writes an audit event for the call.
2. Checks the token with a `TokenReview`, and the right to report with `SubjectAccessReview`s.
3. Checks each incident of the call, and applies the rate limits.
4. Applies the override rules.
5. Creates an `IncidentReport` for each incident, when the history is on.
6. Merges the call into the `Incident` of the node, as the full state of each reason that the call names. An `INFO`
   incident or a dry run names no reason.

**What it writes:**

- The `Incident` with the name of the node: one entry for each type, and one impact for each entity, reason and agent.

### 4. Quarantine Stage

**What it reads:**

- An `Incident` with an unresolved entry, the cached `Node`, and the quarantine policy of the top rule.

**What it writes:**

- A merge patch of the `Node`: the cordon, the taint and the label of the policy.
- `status.quarantine` and the condition `Quarantined` of the `Incident`.

### 5. Drain Stage

**What it reads:**

- An `Incident` with `Quarantined` `True`, and the drain policy of the top rule.
- The pods of the node, and their device annotations for a partial drain.

**What it writes:**

- Evictions and deletions of pods, and a `DrainRequest` for the pods of the mode `External`.
- `status.drain` and the condition `Drained`.

### 6. Log Collection Stage

**What it reads:**

- An `Incident` with `Drained` `True`, and the log collection policy of the top rule.

**What it writes:**

- One pod that collects the logs of the node.
- `status.logCollection` and the condition `LogCollected`.

### 7. Remediation Stage

**What it reads:**

- An `Incident` with `LogCollected` `True`.
- The remediation and revalidation policies of the top rule.

**What it writes:**

- A `RemediationRequest` for each recovery step, and a `ValidationRequest` after the impact resolves.
- `status.remediation` and the condition `Remediated`.

### 8. Incident Controller

**What it reads:**

- Each `Incident`.

**What it writes:**

- The resolve of the impacts with tests after a passed validation.
- The copies of the impacts of an escalation in the node entry.
- The delete of an `Incident` with no impact one minute after its creation.
- The delete of an `Incident` after the unquarantine of its node.
- The delete of an `Incident` with no activity for 14 days, but not of a paused `Incident`.

It writes no `Node`. At the end of each reconcile, it sets the gauges of the node: the unresolved failures and the
state.

---

## Sequence Diagrams

### Scenario 1: a Node Failure to a Quarantine

```mermaid
sequenceDiagram
    participant AG as Agent
    participant AS as apiserver
    participant INC as Incident
    participant Q as Quarantine stage
    participant IC as Incident controller
    participant K8S as Kubernetes API

    AG->>AS: Report(CRITICAL DeviceFellOffBus, ladder REBOOT on NODE)
    AS->>AS: TokenReview, SubjectAccessReview, validation, rate limits
    AS->>INC: create the Incident, entry NodeFailed
    AS-->>AG: OK

    INC-->>Q: watch event
    Q->>K8S: PATCH Node (spec.unschedulable=true)
    Q->>INC: status.quarantine, Quarantined=True

    INC-->>IC: watch event
    IC->>IC: gauges of the node: entry NodeFailed unresolved, state quarantined
```

### Scenario 2: the Full Flow

```mermaid
sequenceDiagram
    participant AG as Agent
    participant AS as apiserver
    participant ST as Stages
    participant RP as Remediation plugin
    participant LC as Validation controller

    AG->>AS: Report(CRITICAL, ladder REBOOT on NODE)
    AS->>ST: Incident
    ST->>ST: quarantine, drain, log collection
    ST->>RP: RemediationRequest (REBOOT)
    RP->>ST: Accepted=True, then Succeeded=True
    AG->>AS: Report(RESOLVED)
    AS->>ST: impact resolved
    ST->>LC: ValidationRequest (the tests of the rule)
    LC->>ST: phase Succeeded
    ST->>ST: Remediated=True, unquarantine the node
    ST->>ST: the incident controller deletes the Incident
```

---

## Data Transformations

### gRPC to IncidentReport

With the history on, the apiserver creates one `IncidentReport` for each incident of a call. The token gives the node
and the agent. The name is a new UUIDv7, which sorts by time:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: IncidentReport
metadata:
  name: 01a2aca5-d1b0-70de-ab44-8d0338084c3c
spec:
  node: gpu-node-17
  agent: gpu-health/gpu-health-check
  reason: GpuXidError
  status: CRITICAL
  impacts:
  - scope: DEVICE
    componentKind: gpu
    id: gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71
  recoveryLadder:
  - scope: DEVICE
    action: COMPONENT_RESET
  - scope: NODE
    action: REBOOT
  measurements:
    xid: {"@type": "type.googleapis.com/google.protobuf.Int64Value", "value": "79"}
```

### gRPC to Incident

The apiserver puts each impact in an entry of the `Incident`. The status and the first recovery step give the type of
the entry:

| Impact | `CRITICAL` | `WARNING` |
| --- | --- | --- |
| A device whose first recovery step acts on the device, or with no ladder | `DeviceFailed` | `DeviceDegraded` |
| The node, or a device whose first recovery step acts on the node | `NodeFailed` | `NodeDegraded` |

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: Incident
metadata:
  name: gpu-node-17
spec:
  nodeMeta:
    name: gpu-node-17
    uid: 5c2f6a1e-8d4b-4f0a-9b3e-2a7c1d9e6f40
  incidents:
  - type: DeviceFailed
    impact:
    - entity: gpu/gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71
      reason: GpuXidError
      agent: gpu-health/gpu-health-check
      recoveryLadder:
      - scope: DEVICE
        action: COMPONENT_RESET
      - scope: NODE
        action: REBOOT
      resolved: false
      revision: 1
  - type: DeviceDegraded
  - type: NodeFailed
    selector:
      kind: Node
      match: gpu-node-17
  - type: NodeDegraded
    selector:
      kind: Node
      match: gpu-node-17
```

### Incident to Metrics

At the end of each reconcile, the incident controller sets the gauges of the node from the `Incident`. Each entry type
and reason with an unresolved impact gives a series. While `Quarantined` is `True`, the gauge of the state has one
series:

```text
accelerator_health_incident_entry_unresolved{node="gpu-node-17",reason="GpuXidError",type="DeviceFailed"} 1
accelerator_health_incident_state{node="gpu-node-17",state="quarantined"} 1
```

### Incident to RemediationRequest

The remediation stage creates one `RemediationRequest` for each recovery step that it runs:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: RemediationRequest
metadata:
  name: d9e5f1dd18855e5a-component-reset-1
  ownerReferences:
  - apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
    kind: Incident
    name: gpu-node-17
    controller: true
spec:
  impactSelector:
    kind: gpu
    match: gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71
  recoveryAction: COMPONENT_RESET
```

The name has the first 16 hexadecimal digits of the SHA-256 of `<node>/<kind>/<match>`. Then it has the action in lower
case, with a hyphen in place of each underscore. Then it has the revision of the entity: the sum of the revisions of
its impacts. Thus a repeated failure gets a new request.

### Incident to ValidationRequest

After the impacts of the entity resolve, the remediation stage tests it with a `ValidationRequest` of the same name:

```yaml
apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationRequest
metadata:
  name: d9e5f1dd18855e5a-component-reset-1
spec:
  trigger: Revalidation
  targets:
  - name: gpu-node-17
    device:
      kind: gpu
      match: gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71
  tests:
  - dcgm-diag-test
```

---

## Data Flow Summary

| Source | Data Format | Transport | Destination | Action |
| --- | --- | --- | --- | --- |
| Agent | `Incidents` (protobuf) | gRPC over TLS | apiserver | Report the incidents. |
| Preflight check | `Incidents` (protobuf) | gRPC on a unix socket | node-agent | Report the incidents of the node. |
| apiserver | `Incident` | Kubernetes API or database | Incidents | Merge the incidents. |
| apiserver | `IncidentReport` | Kubernetes API or database | IncidentReports | Keep the history. |
| Quarantine stage | `Node` merge patch | Kubernetes API | Nodes | Cordon, taint or label. |
| Drain stage | `Eviction`, `DrainRequest` | Kubernetes API | Pods, drain plugin | Move the pods. |
| Log collection stage | `Pod` | Kubernetes API | Pods | Collect the logs. |
| Remediation stage | `RemediationRequest` | Kubernetes API | Remediation plugin | Repair the entity. |
| Remediation stage | `ValidationRequest` | Kubernetes API | Validation controller | Test the entity. |
| Incident controller | Gauges of each node | Metrics endpoint | Prometheus | Show the failure and the state. |

---

## Connection Methods

### gRPC Connections

- **Service**: `incident.IncidentServiceV1`, method `Report`.
- **Server**: the apiserver, on the port `50051` of the Service `apiserver`.
- **Transport**: TLS with the certificate of the apiserver. The CA is in the ConfigMap `apiserver-ca`.
- **Credentials**: the token of a service account for the audience `incident-service.accelerator-health.node.x-k8s.io`.
- **Node socket**: the node-agent serves the same API on `/var/run/accelerator-health/incident-service.sock`.

### Kubernetes API Connections

- **Authentication**: each controller uses the token of its own ServiceAccount, `<controller>-controller`.
- **Authorization**: RBAC, with one `ClusterRole` for each controller.
- **Writes**: server-side apply of the stage statuses, and merge patches of a quarantine.

### Database Connections

- **CRD mode**: the Incidents and the IncidentReports are custom resources. The pipeline needs no database.
- **History mode**: the Incidents are custom resources, and the IncidentReports are in MongoDB or PostgreSQL. Only the
  apiserver connects to the database.
- **Database mode**: the Incidents and the IncidentReports are in MongoDB. Only the apiserver connects to the database.
  The controllers read the Incidents through the apiserver. See [Storage Modes](external-datastore.md).

---

## Key Points

1. **One object for each node**: the `Incident` holds the failures of the node and the progress of each stage.
2. **Level triggered**: each reconcile reads the current state, and repeats an action that someone undid.
3. **One writer for each part**: each stage writes only its own status and condition.
4. **Kubernetes native**: each action is a Kubernetes API call, and an audit log records it. The audit log of the
   kube-apiserver records the requests that reach it. The audit file of each apiserver pod records the gRPC calls. With
   a database, it also records the requests of the API of the apiserver: the direct requests of the controllers and the
   writes of the incident service. See [Audit Logs](audit-logging.md).
5. **Plugins at the edges**: the core creates requests, and the plugins do the vendor-specific work.
