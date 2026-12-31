# The Apiserver

## Overview

The apiserver is the front door of the pipeline. Each report of an agent goes through it. It serves three APIs:

- **The incident gRPC API**: the agents report their incidents, and the apiserver writes them into the `Incident` of
  each node.
- **The preflight webhook**: the kube-apiserver sends it the new pods, and it adds the preflight checks to them.
- **The API of its database**: with MongoDB or PostgreSQL, it serves the resources of the database as an aggregated
  API server: the Incidents and the IncidentReports, or only the IncidentReports in the history mode.

### Why Do You Need This?

Many agents on many nodes report failures. Without one front door, each agent needs the rights to write the
`Incident` of its node. Then a bad agent can change the failures of other nodes. The apiserver gives:

- **One check for each call**: the token, the rights of the caller, the form of each incident, and the rate limits.
- **One writer of the incidents**: only the apiserver creates an `Incident` and adds the impacts of the agents to it.
- **A record of each call**: an audit event, and with the history on, an `IncidentReport` for each incident.

## How It Works

Each `Report` call goes through these steps, in order. The first step that refuses the call ends it:

| Step | What it checks | Reply when it refuses |
| --- | --- | --- |
| 1. Calls in flight | At most 500 calls at one time in each replica, before the apiserver reads the request. | `RESOURCE_EXHAUSTED` |
| 2. Metrics and log | Counts and logs each call, also a call that a later step refuses. | |
| 3. Audit | Writes an audit event for the call, also for a call that a later step refuses. | |
| 4. Token form | A bearer token, a compact JWS of three parts, with at most 8,192 bytes. | `UNAUTHENTICATED` |
| 5. Authentication | A `TokenReview` of the token for the audience of the API. | `UNAUTHENTICATED` or `UNAVAILABLE` |
| 6. Authorization | The token names a pod and its node. `SubjectAccessReview`s check the verb `report` on `incidents`. | `PERMISSION_DENIED`, `INVALID_ARGUMENT` or `UNAVAILABLE` |
| 7. Validation | The size of the call, and the form of each incident. | `INVALID_ARGUMENT`, `PERMISSION_DENIED` or `UNIMPLEMENTED` |
| 8. Primary rate limit | The requests of each node. | `RESOURCE_EXHAUSTED` |
| 9. Secondary rate limit | The state changes of each impact. | `RESOURCE_EXHAUSTED` |
| 10. Override rules | The rules change the status or the ladder of an incident. Then the validation runs again. | `FAILED_PRECONDITION` |
| 11. Write | The merge into the `Incident`, and the `IncidentReport`s of the history. | `FAILED_PRECONDITION`, `UNAVAILABLE` or `INTERNAL` |

A call over the limit of calls in flight gets no audit event. The metric
`accelerator_health_grpc_rate_limit_refusals_total` with the label `limit="inflight"` counts it.

One bad incident refuses the call, and a refused call writes nothing. A failed write can still leave a part of the call
in the `Incident`.

### The Merge into the Incident

The apiserver writes each call into the `Incident` with the name of the node of the call:

1. It skips each `INFO` incident and each dry run. Only the history keeps them.
2. It reads the live `Incident`, or starts an empty one with four entries.
3. A `RESOLVED` incident resolves the open impacts of its reason and entity that the agent opened.
4. Each `CRITICAL` or `WARNING` incident adds or updates one impact for each entity, by the key entity, reason and
   agent. A resolved impact that opens again gets a `revision` one higher. A new impact starts at 1.
5. It drops the new impacts of an entry that no rule of the `PipelinePolicy`s selects. It never drops the end of a
   failure.
6. It refuses the write when a check fails. It does not write when no impact changed.

The write checks refuse these calls:

- A call for a deleted `Incident` that waits for its finalizer: the reply is `UNAVAILABLE`. Send the call again after
  the delete.
- A call that gives a stored impact another ladder.
- A `RESOLVED` for an open impact with validation tests: a passed test resolves it.
- A call that makes the `Incident` hold more than 8 impacts.

The last three refusals reply `FAILED_PRECONDITION`: the same call fails again. A call that loses a race with another
write of the `Incident` gets `UNAVAILABLE`: send it again. When the kube-apiserver refuses a write for the rights of
the apiserver, the reply is `INTERNAL`.

A refusal writes nothing, but the write is not one step. For a new node, the apiserver first creates an empty
`Incident`. Then it sends one apply for each entry type and entity whose impacts the call changes. The incident
controller deletes an `Incident` with no impact one minute after its creation, such as when a call ends before its first
apply. A call writes its first impact well within that minute.

When an apply fails, such as after a lost race, the reply is `UNAVAILABLE`, and the `Incident` keeps the earlier
applies. The stages can act on them. The agent sends the whole call again, and the apiserver applies only the changes
that the `Incident` still needs.

### The Node of a Call

Each replica keeps a cache of the `Node`s: their names and UIDs, from a watch of their metadata. The cache takes about
45 MB for 100,000 nodes. Before a write, the apiserver reads the UID of the `Node` of the call from this cache. It
sends no request for the `Node` to the kube-apiserver:

- A new `Incident` gets the UID of its `Node`, and the `Node` owns it.
- A call for the `Incident` of an earlier `Node` with the same name gets `UNAVAILABLE`. The garbage collector deletes
  that `Incident`, because its `Node` is gone.
- The cache can be late by a moment. A new `Node` that is not in the cache yet gets `UNAVAILABLE` with `the Node does
  not exist`. A replaced `Node` that the cache has with its old UID can get `UNAVAILABLE` with `belongs to an earlier
  Node`. The agent sends the call again. The apiserver never reads the `Node` from the kube-apiserver in place of the
  cache.

### Override Rules

The override rules change an incident before the write. A rule is a CEL expression on the variable `report`: an
incident of the call, as its `IncidentReport` has it. The first rule that matches an incident sets its status, its
recovery ladder, or both:

```yaml
apiserver:
  overrideRules:
  - name: suppress-xid-109
    when: "report.reason == 'SysLogsXIDError' && 'xid' in report.measurements && report.measurements.xid.value == '109'"
    override:
      status: INFO
  - name: nvlink-reset-then-reboot
    when: "report.reason == 'GpuNvlinkWatch' && report.status == 'CRITICAL'"
    override:
      recoveryLadder:
      - scope: DEVICE
        action: COMPONENT_RESET
      - scope: NODE
        action: RESTART_BM
```

The rules work in this way:

- They run after the authentication, the RBAC and the validation. Thus a rule can raise an `INFO` incident.
- The validation then checks the changed call again. A call that a rule makes invalid gets `FAILED_PRECONDITION`,
  with the message of the validation.
- The rate limits count the call as the agent sent it.
- The history keeps the changed incident, with the rule in the annotation
  `accelerator-health.node.x-k8s.io/override-rule` of its `IncidentReport`.
- A rule that fails to evaluate fails its call with `FAILED_PRECONDITION`.
- A change of the rules can give an impact of an `Incident` another ladder. Then the apiserver refuses its reports.

See [Override Rules](configuration/apiserver.md#override-rules) for the format.

### Rate Limits

Each replica of the apiserver keeps its own limits:

| Limit | Default | Counts | Reply |
| --- | --- | --- | --- |
| Primary | 2 requests a minute, burst 2 | The requests of each node. | `RESOURCE_EXHAUSTED` |
| Primary, `INFO` tier | 4 requests a minute, burst 4 | The requests of each node with only `INFO` incidents. | `RESOURCE_EXHAUSTED` |
| Secondary | 2 changes in 5 minutes | The state changes of each impact: an open or a resolve. | `RESOURCE_EXHAUSTED` |
| Calls in flight | 500 | The calls that a replica runs at one time. | `RESOURCE_EXHAUSTED` |

An invalid call takes no token. A request over a rate limit also takes no token. An agent that gets
`RESOURCE_EXHAUSTED` sends the call again later: its next periodic report also recovers the state.

### History

With `apiserver.history.enabled`, the apiserver creates one `IncidentReport` for each incident of each call that passes
the steps 3 to 10:

- It creates a report also for an `INFO` incident, a dry run, and a dropped incident.
- The name of each report is a new UUIDv7, so the names sort by the time of the create. A report that an agent sends
  again gets a new `IncidentReport`. For the reports of the database, the apiserver refuses a report with another
  name. For the reports of custom resources, the webhook of the apiserver refuses it when
  `apiserver.incidentWebhook.enabled` is on.
- A failed create of a report does not fail the call. The metric
  `accelerator_health_incident_service_lost_reports_total` counts the reports that the apiserver did not create.
- `apiserver.history.storage` (`--history-storage`) places the reports: `crd` for custom resources, or `database` for
  the database of the apiserver. See [Storage Modes](external-datastore.md).
- In the database, the storage deletes the reports after the retention `apiserver.history.retention`
  (`--history-retention`), one week by default. See [Retention](#retention).
- As custom resources, the incidentreport controller of the controller-manager deletes each report one hour after its
  creation. The flag `--history-retention` does not apply to them. Keep the history off in the CRD mode, or use the
  history mode. See [The Cost of Reports as Custom Resources](#the-cost-of-reports-as-custom-resources).
- A reader lists the reports, and watches them from the `resourceVersion` of the list. See
  [Write an Exporter](event-exporter.md).
- In the database, a list with no `limit` gets all the reports, up to 1,000. With more reports, it gets
  `400 BadRequest`: set a `limit`, and send the `continue` token of each page to get the next page. The largest page
  has 1,000 reports, and a page has no `remainingItemCount`. `kubectl get` lists in pages of 500.
- A list with a selector reads at most 100,000 reports for one page. A page can then have fewer reports than its
  `limit`, or none, and a `continue` token. A list with a selector and no `limit` gets `400 BadRequest` when it reads
  more reports.
- A page at the `resourceVersion` of its `continue` token has the reports up to that revision. Thus a long export
  does not get `410 Gone` for its next page. The page does not have the reports that the retention deleted after that
  revision.

#### The Cost of Reports as Custom Resources

When the `IncidentReport`s are custom resources, as in the CRD mode, keep the history off. The history mode keeps them
in a database, and the `Incident`s as custom resources. With
the history on, each `Report` call also creates an `IncidentReport`. Each report has about 3 KB in etcd, and 16 to 20 KB
in the memory of the kube-apiserver. The incidentreport controller deletes each report one hour after its creation.
Thus each report also costs a delete, and etcd keeps the reports of about one hour.

A measurement of the CRD mode held 800 `Report` calls a second with the history, and at least 1,400 without it. After
the rate of 1,200 calls a second with the history, etcd had 5.69 GiB and 2,046,882 keys. After the rate of 2,000 calls
a second without the history, it had 4.20 GiB and 128,451 keys. At such rates, keep the history in a database.

#### Retention

The retention of the database deletes the reports with no `DELETED` event. A watch of the reports does not see the
delete. A reader sees it when it lists again. Long-term history goes to a log store, through an exporter that watches
the reports. See [Write an Exporter](event-exporter.md).

| Storage of the reports | How the reports go | How long a report stays |
| --- | --- | --- |
| PostgreSQL | Each UTC week of the UUIDv7 names has a partition of the table of the reports. The apiserver drops a partition when its newest report is older than the retention. | The retention, plus up to one week. |
| MongoDB | A TTL index deletes each report after the retention, from the time of its create. The TTL monitor of MongoDB runs each 60 seconds. | The retention, plus up to 60 seconds, and more when MongoDB is busy. |
| CRD | The incidentreport controller deletes each report one hour after its creation, with a UID precondition. The chart runs it with `apiserver.history.storage: crd`. | About one hour. |

### The Preflight Webhook

The apiserver serves the preflight webhook on its secure port, at the path `/preflight/mutate`. At its start, each
replica writes the entry of the `MutatingWebhookConfiguration` from the `Preflight` rules of the `LifecyclePolicy`s.
See [Preflight](preflight.md).

### The API of the Incidents

With a database, the apiserver serves the resources of the database in the API group
`api.accelerator-health.node.x-k8s.io`: the Incidents of `apiserver.incidents.storage: database`, and the
IncidentReports of `apiserver.history.storage: database`. The history mode keeps the Incidents as custom resources,
and the apiserver serves only the IncidentReports. The kube-apiserver sends the requests of the users to the apiserver
through an `APIService`, and the controllers send theirs straight to the apiserver. `kubectl get incidents` works as in
the CRD mode. See [Storage Modes](external-datastore.md).

For the Incidents of the database, the apiserver checks each write of the spec of an `Incident`. A user changes only
`spec.responsePaused`. The incident controller only resolves impacts with tests, and adds the copies of escalations.

The apiserver checks the rights of each request with a `SubjectAccessReview` to the kube-apiserver, and keeps each
answer for 10 seconds. A request on one object, such as a status apply of an `Incident`, first gets the same check with
no name. In a `SubjectAccessReview`, no name means all the objects of the resource. RBAC allows that only by a rule with
no `resourceNames`, and such a rule allows each name. Thus an allowed answer also allows the object of the request, and
one review serves all the `Incident`s of a controller for 10 seconds.

When the check with no name does not allow the request, the apiserver checks it with the name, as a rule with
`resourceNames` needs. Such a user costs one more review, and the cache keeps that answer too. An authorization webhook
of the kube-apiserver must read no name in the same way. A webhook that allows all the objects of a resource but denies
one of them loses that denial in the API of the apiserver.

### The Direct Path of the Controllers

For the Incidents of the database, the controllers send each request of the group
`api.accelerator-health.node.x-k8s.io` straight to the Service `apiserver`, on the port 443. This path is always on,
and no value turns it off. Every other request of the controllers, such as the discovery of `/apis`, goes to the
kube-apiserver, so the controllers keep one shared cache.

- The controller-manager trusts the certificate of the apiserver with the CA of the ConfigMap `apiserver-ca`. The
  chart mounts it, and sets the flags `--apiserver-url` and `--apiserver-ca-file`.
- Each controller sends the token of its own ServiceAccount. The apiserver checks the token with a `TokenReview`, and
  keeps the answer for 10 seconds. It checks the rights with the same `SubjectAccessReview`s as on the path through
  the kube-apiserver. Thus the RBAC of the controllers stays the same.
- These requests do not pass the API Priority and Fairness, nor the audit log, of the kube-apiserver. The in-flight
  limit and the audit file of the apiserver apply to them. See
  [Requests in Flight](configuration/apiserver.md#requests-in-flight) and [Audit Logs](audit-logging.md).
- A request of a user, such as `kubectl get incidents`, still goes through the kube-apiserver.

A measurement with the Incidents in MongoDB sent the requests of the controllers through the kube-apiserver. In a burst
of 5,000 failures, the aggregation layer answered 95 requests of `Incident`s a second with `503`. Its proxy took about
14.5% of the CPU of the kube-apiserver at 50 `Incident`s a second. The direct path has no such answers, and one hop
less.

### The Webhook of the Custom Resources

In the CRD and the history modes, the kube-apiserver stores the `Incident`s. The webhook of the apiserver runs the
checks of the database on their writes. It is off by default. With it off, RBAC alone protects the `Incident`s: a user
who may patch an `Incident` can change its impacts. Turn it on in production with `apiserver.incidentWebhook.enabled`,
the flag `--incident-webhook-enabled`. The apiserver then serves the webhook at the path `/incidents/validate`. The
chart creates its `ValidatingWebhookConfiguration` `<namespace>-incidents`:

- The webhook checks each create and each spec update of an `Incident`, and each create of an `IncidentReport` that is
  a custom resource.
- The writer of a request comes from its user. The user of the apiserver is the incident service: a
  `SelfSubjectReview` at the start gives it. The flag `--incident-controller-service-account` names the incident
  controller. Each other user changes only `spec.responsePaused`.
- The status, the deletes and the updates that keep the spec do not go to the webhook.
- The failure policy is `Fail`. Thus a write of a spec needs a ready apiserver.

## Configuration

For each flag and chart value, see [Apiserver Configuration](configuration/apiserver.md). For the callers and their
rights, see [Authentication](configuration/authentication.md).

```yaml
apiserver:
  replicas: 2
  grpcPort: 50051
  mongodb:
    enabled: true
    uriSecret:
      name: mongodb-uri
  history:
    enabled: true
    storage: database
  grpc:
    primaryRateLimit:
      enabled: true
      perMinute: 2
      burst: 2
    secondaryRateLimit:
      enabled: true
      changes: 2
      window: 5m
```

The history needs `history.storage`. This example keeps the reports in MongoDB, the history mode. See
[Storage Modes](external-datastore.md).

## Key Features

### High Availability

- Each replica serves the same APIs, keeps no state that another replica needs, and runs no controller.
- The chart runs 2 to 4 replicas with a `HorizontalPodAutoscaler`, a `PodDisruptionBudget` and a spread across nodes.
- A gRPC connection closes after 10 minutes, so that a rollout spreads the agents over the new replicas.
- A connection with no call for 30 seconds closes. Keep the default load balancer `pick_first` of gRPC in an agent.

### One Certificate

The apiserver serves one certificate on all its ports: the secure port and the gRPC port. A certificate watcher loads
the files again when they change. A bad certificate at the start stops the apiserver.

### Readiness

`/readyz` fails in these cases:

- The cache of the `Node`s has no first list yet. The apiserver needs the rights to list and watch the `Node`s.
- The apiserver did not write the entry of the preflight webhook yet. It writes the entry at its start.
- For the Incidents of the database, the cache of the `Incident`s has no first list yet.
- With a database, three reads of the revision of the database in a row failed. The apiserver reads it each 10
  seconds. `/readyz` passes again after a read that succeeds.

### Graceful Shutdown

At SIGTERM, `/readyz` fails first, so that the Service removes the pod. At the same time, the gRPC server refuses each
new call, and gives the calls in flight up to 20 seconds to end. The generic API serves for `shutdownDelaySeconds`
more, 10 seconds by default. The generic server stops last. An agent sends a refused call again, and the Service sends
it to another replica.

### When No Apiserver Is Ready

Both webhooks have the failure policy `Fail`. Thus an outage of the apiserver stops these writes and calls:

- The preflight webhook: the kube-apiserver refuses each new pod that the webhook matches, after a wait of up to 10
  seconds.
- The webhook of the custom resources, when it is on: the kube-apiserver refuses each write of the spec of an
  `Incident`, and each create of an `IncidentReport` that is a custom resource.
- The incident gRPC API: each caller gets `UNAVAILABLE`, and must try again later.
- With a database, the API of its resources stops. For the Incidents of the database, the controllers try again until
  an apiserver is ready.

Two or more replicas and the `PodDisruptionBudget` keep an apiserver ready through a drain or a rollout.

### Policies at the Start

The apiserver reads the `PipelinePolicy`s, the `LifecyclePolicy`s, the `ValidationTest`s and the override rules once,
at its start. The controller-manager also reads the policies and the tests once, at its start. A bad rule stops the
start. After a change of a `PipelinePolicy`, a `LifecyclePolicy` or a `ValidationTest`, restart both Deployments, and
wait for their rollouts:

```bash
kubectl -n kube-accelerator-health-operator rollout restart deployment/apiserver deployment/controller-manager
kubectl -n kube-accelerator-health-operator rollout status deployment/apiserver
kubectl -n kube-accelerator-health-operator rollout status deployment/controller-manager
```

Until the rollouts end, the old pods act on the old policies. A change of only the override rules needs only a restart
of the apiserver.

## Troubleshooting

- For each refusal of a call and its fix, see [Write an Agent](agents.md#troubleshoot-a-refused-call).
- The line `gRPC call` of the log of the apiserver gives the code and the message of each call that fails.
- `kubectl -n kube-accelerator-health-operator logs deployment/apiserver` shows the log of one replica.

## Known Limits

- An `Incident` holds at most 8 impacts, and its impacts stay until its delete. A ninth impact gets
  `FAILED_PRECONDITION`.
- The webhook of the custom resources is off by default. Then a user who may patch an `Incident` can change its
  impacts.
- With the webhook on, the writes of the spec of an `Incident` fail while no apiserver is ready. The creates of an
  `IncidentReport` also fail.
- In the database, the IncidentReports serve no delete. A watch of the reports needs the `resourceVersion` of a
  list: a watch with no `resourceVersion`, or with `0`, gets `400 BadRequest`. `kubectl get --watch` works, because it
  lists first.
