# Runbook: Incident Service

## Overview

The incident service of the apiserver takes the reports of the agents on its gRPC API. It writes the `Incident` of
each node, and the `IncidentReport`s of the history. This page covers these symptoms:

| Symptom | Metric |
| --- | --- |
| The gRPC API refuses the credentials of callers. | `accelerator_health_grpc_auth_refusals_total` with the code `Unauthenticated`, `PermissionDenied` or `InvalidArgument` |
| The gRPC API refuses calls with `Unavailable`: the reviews of the kube-apiserver fail. | `accelerator_health_grpc_auth_refusals_total` with the code `Unavailable` |
| A rate limit refuses reports. | `accelerator_health_grpc_rate_limit_refusals_total` |
| The writes of the `Incident`s fail. | `accelerator_health_incident_service_incident_writes_total` with the result `error` or `invalid` |
| The history lost `IncidentReport`s. | `accelerator_health_incident_service_lost_reports_total` |
| No replica of the apiserver runs. | `accelerator_health_incident_service_incidents_received_total` has no series. |

The log of the apiserver has a line `gRPC call` for each call that fails, with its code and its message. Each replica
logs only its own calls, so read the logs of all the apiserver pods:

```bash
kubectl -n kube-accelerator-health-operator logs -l app.kubernetes.io/component=apiserver --prefix --tail=-1 | grep 'gRPC call'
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
does not answer a review or refuses it with a `429`, the call gets `Unavailable` at once. Then the agents cannot report
failures.

1. Check the kube-apiserver and its webhooks of authentication and authorization.
2. Check the rights of the apiserver to create the reviews:

   ```bash
   kubectl auth can-i create tokenreviews \
     --as=system:serviceaccount:kube-accelerator-health-operator:apiserver
   kubectl auth can-i create subjectaccessreviews \
     --as=system:serviceaccount:kube-accelerator-health-operator:apiserver
   ```

3. Check the API Priority and Fairness of the kube-apiserver. A full priority level refuses the reviews and the writes
   of the `Incident`s with a `429`. A refused review gives `Unavailable` with `token validation unavailable` or
   `the authorization is unavailable`. A refused write gives `Unavailable` with
   `the kube-apiserver has too many requests`.

## Rate Limits

The labels of the metric name the limit and the tier. A refused report can hold a `CRITICAL` or a `RESOLVED`. The relay
of the node-agent does not send a refused report again.

### The Limits `primary` and `secondary`

Find the agent that sends too many reports first. The message of each refused call names the node of the primary
limit, or the impact of the secondary limit:

```bash
kubectl -n kube-accelerator-health-operator logs -l app.kubernetes.io/component=apiserver --prefix --tail=-1 | grep 'gRPC call' | grep ResourceExhausted
```

A device that changes its state often can use all the state changes of an impact. Correct the agent before you raise
a limit. The values `apiserver.grpc.primaryRateLimit` and `apiserver.grpc.secondaryRateLimit` set the limits.

### The Limit `inflight`

A replica refuses a call over its limit of calls in flight with `ResourceExhausted`, before it reads the call. Thus
the log has no line of the call, and the audit has no event. Check these points:

1. The rate of the refusals of each replica:

   ```promql
   sum by (pod) (rate(accelerator_health_grpc_rate_limit_refusals_total{limit="inflight"}[5m]))
   ```

2. The time of the calls. Slow calls stay in flight longer, so the limit refuses more calls:

   ```promql
   histogram_quantile(0.99, sum by (le, pod) (rate(grpc_server_handling_seconds_bucket{grpc_method="Report"}[5m])))
   ```
3. The health of the backends: the kube-apiserver for the custom resources, and the database for its resources. A
   slow write of the `Incident`s keeps the calls in flight. See [Failed Writes and Lost Reports](#failed-writes-and-lost-reports).
4. The limit: the value `apiserver.grpc.maxCallsInFlight`, 500 calls by default for each replica. Raise it only when
   the backend has capacity, or add replicas.

## No Replica of the Apiserver

When Prometheus gets the metrics of no replica of the apiserver, the metric
`accelerator_health_incident_service_incidents_received_total` has no series, in each storage mode. Each replica
serves it, so Prometheus must scrape the apiserver: with the `PodMonitor` of the chart (`metrics.podMonitor.enabled`),
or with a scrape of your own. With no replica, the agents cannot report, and the API of the resources of the database is not
available. Find why the pods do not start:

```bash
kubectl -n kube-accelerator-health-operator get pods -l app.kubernetes.io/component=apiserver
kubectl -n kube-accelerator-health-operator describe deployment apiserver
```

A pod that does not start often has a bad TLS `Secret`, a bad CA bundle, or no access to its database. Read the
log of the last start of a pod with `kubectl logs --previous`.

## Failed Writes and Lost Reports

The metric `accelerator_health_incident_service_incident_writes_total` counts the writes by result. The result
`invalid` is a write that a check of the service or of the API refused: the call gets `FailedPrecondition`, and the
agent does not send it again. The result `error` is another failed write. Its call gets `Unavailable`, or `Internal`
when the kube-apiserver refuses the rights of the apiserver:

- For the custom resources, check the kube-apiserver. See [CRD Mode](crd-mode.md).
- For the resources of the database, check the database. See [Datastore Connection](datastore-connection.md).

The result `no_node` is a refusal that the agent sends again: the cache of the `Node`s of a replica does not have the
`Node` of a new `Incident` yet. Many of them for one `Node` over minutes can show a replica whose watch of the `Node`s
fails. The log of that replica then shows the failed list or watch.
Check the rights of the apiserver:

```bash
kubectl auth can-i watch nodes --as=system:serviceaccount:kube-accelerator-health-operator:apiserver
```

The metric `accelerator_health_incident_service_lost_reports_total` counts the `IncidentReport`s that the history did
not write. The reason `cancelled` is a call that ended before its report. The reason `late` is a report that the call
stopped: the history did not end 1 second after the write of the `Incident`, for example while the database is slow.
The reason `failed` is a failed write.
