# Runbook: Incident Service

## Overview

The incident service of the apiserver takes the reports of the agents on its gRPC API. It writes the `Incident` of
each node, and the `IncidentReport`s of the history. This page covers these alerts:

| Alert | Fires when |
| --- | --- |
| `AcceleratorHealthCredentialAbuseSuspected` | The gRPC API refuses the credentials of callers for 10 minutes. |
| `AcceleratorHealthAuthReviewsUnavailable` | The gRPC API refuses calls with `Unavailable` for 5 minutes. |
| `AcceleratorHealthReportsRateLimited` | A rate limit refused reports in 10 minutes. |
| `AcceleratorHealthIncidentWriteFailures` | The writes of the `Incident`s fail. |
| `AcceleratorHealthReportsLost` | The history lost `IncidentReport`s in 10 minutes. |

The log of the apiserver has a line `gRPC call` for each call, with its code and its message:

```bash
kubectl -n kube-accelerator-health-operator logs deployment/apiserver | grep 'gRPC call'
```

## Refused Credentials

The metric `accelerator_health_grpc_auth_refusals_total` counts the refusals by gRPC code. Find the caller in the line
`gRPC call`. The table in [Troubleshoot a Refused Call](../agents.md#troubleshoot-a-refused-call) gives the fix of
each message. These causes are common:

- An agent sends a token for another audience. The chart value `apiserver.grpc.tokenAudience` sets the audience.
- No `RoleBinding` gives a `Role` of the chart to the agent.
- An agent reports for another node. The node of the token of a pod is the only node of its reports.

Many refusals from one account can show a stolen token. Delete the pod of the token, and check its RBAC.

## Unavailable Reviews

The apiserver checks each token with a TokenReview, and each right with a SubjectAccessReview. When the kube-apiserver
does not answer, the call gets `Unavailable`, and the agents cannot report failures.

1. Check the kube-apiserver and its webhooks of authentication and authorization.
2. Check the rights of the apiserver to create the reviews:

   ```bash
   kubectl auth can-i create tokenreviews \
     --as=system:serviceaccount:kube-accelerator-health-operator:apiserver
   kubectl auth can-i create subjectaccessreviews \
     --as=system:serviceaccount:kube-accelerator-health-operator:apiserver
   ```

3. Check the API Priority and Fairness of the kube-apiserver. A full priority level refuses the reviews.

## Rate Limits

The labels of the alert name the limit and the tier. A refused report can hold a failure or its end. The relay of the
node-agent does not send a refused report again. Find the agent that sends too many reports first. The message of
each refused call names the node of the primary limit, or the impact of the secondary limit:

```bash
kubectl -n kube-accelerator-health-operator logs deployment/apiserver | grep 'gRPC call' | grep ResourceExhausted
```

A device that changes its state often can use all the state changes of an impact. Correct the agent before you raise
a limit. The values `apiserver.grpc.primaryRateLimit` and `apiserver.grpc.secondaryRateLimit` set the limits.

## Failed Writes and Lost Reports

The metric `accelerator_health_incident_service_incident_writes_total` counts the writes by result. The result
`invalid` is a write that a check of the service or of the API refused. The result `error` is another failed write:

- In the CRD mode, check the kube-apiserver. See [CRD Mode](crd-mode.md).
- In a database mode, check the database. See [Datastore Connection](datastore-connection.md).

The metric `accelerator_health_incident_service_lost_reports_total` counts the `IncidentReport`s that the history did
not write. The reason `cancelled` is a call that ended before its report. The reason `failed` is a failed write.
