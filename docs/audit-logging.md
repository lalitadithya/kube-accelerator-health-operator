# Audit Logs

## Overview

The apiserver writes an audit event for each request that it serves, in the format `audit.k8s.io/v1` of the
kube-apiserver. Each line of an audit file is one JSON event. It tells who sent the request, what the request did,
and what the reply was.

The apiserver writes an event for these requests:

- Each call of the incident gRPC API, also a call that a check refuses. A call over the limit of calls in flight and a
  message that gRPC cannot decode get no event.
- With a database, each request of the API of the resources of the database: the `Incident`s, the `IncidentReport`s,
  or both.

### Why Do You Need This?

- **Accountability**: find which agent reported the failure that cordoned a node, and when.
- **Security**: find the callers that the apiserver refused, and why.
- **One format**: the events have the format of the audit events of Kubernetes, so the tools of your cluster read them.

The writes of the controllers go to the kube-apiserver, so its own audit log records them. Add these rules to the
audit policy of the kube-apiserver, before its other rules. They record the writes of the group
`accelerator-health.node.x-k8s.io` and of the `Node`s, and the evictions and the pod deletes of the drain:

```yaml
- level: Metadata
  verbs: ["create", "update", "patch", "delete", "deletecollection"]
  resources:
  - group: accelerator-health.node.x-k8s.io
  - group: ""
    resources: ["nodes", "nodes/status"]
- level: Metadata
  userGroups: ["system:serviceaccounts:kube-accelerator-health-operator"]
  verbs: ["create"]
  resources:
  - group: ""
    resources: ["pods/eviction"]
- level: Metadata
  userGroups: ["system:serviceaccounts:kube-accelerator-health-operator"]
  verbs: ["delete"]
  resources:
  - group: ""
    resources: ["pods"]
```

The group `system:serviceaccounts:<namespace>` holds the ServiceAccounts of the controllers.

In the database mode, the controllers send their requests of the `Incident`s straight to the apiserver. Thus only the
audit file of the apiserver records them. A request of a user, such as `kubectl`, still goes through the kube-apiserver.
To record it there too, also add the group `api.accelerator-health.node.x-k8s.io` of the `Incident`s.

## How It Works

1. A gRPC interceptor starts an event for each call, before the authentication. Thus it records a refused call too.
   A call over the limit of calls in flight gets no event: the apiserver refuses it before it reads the request. The
   metric `accelerator_health_grpc_rate_limit_refusals_total{limit="inflight"}` counts these calls.
2. The authentication adds the user of the token. The authorization adds the node, the agent, the subresource and the
   decision. A call that the validation refuses for the `Role` of the caller gets the decision `forbid`.
3. At the end of the call, the audit policy decides the level of the event.
4. The apiserver writes the event to the audit file of its pod before the reply.

The generic API server of the apiserver records the requests of its API in the same file.

## What Gets Logged

An event of a call of the incident gRPC API has these fields:

| Field | Value |
| --- | --- |
| `verb` | `report` |
| `requestURI` | `/incident.IncidentServiceV1/Report` |
| `user` | The service account of the token, with its groups. A call with no authenticated user has no user. |
| `objectRef` | The resource `incidents` of the group `accelerator-health.node.x-k8s.io`, with the node as its name. |
| `stage` | `ResponseComplete` |
| `responseStatus.code` | The gRPC code of the reply as an HTTP status code, such as `403` for `PERMISSION_DENIED`. |
| `annotations` | The agent, the subresource that allows the call, and the decision `allow` or `forbid`. |
| `requestObject` | The call as JSON, at the level `Request` or `RequestResponse`. |

The annotations have these keys:

| Key | Value |
| --- | --- |
| `accelerator-health.node.x-k8s.io/agent` | The agent of the call, as `namespace/name`. |
| `accelerator-health.node.x-k8s.io/subresource` | `self-info`, `self-all` or `any-all`. |
| `authorization.k8s.io/decision` | `allow` or `forbid`. |

A message that gRPC cannot decode gets no event, because gRPC refuses it before the interceptors.

## Log File Location and Format

- **Folder**: `/var/log/kube-accelerator-health-operator/audit` on the node of each apiserver pod, a `hostPath` volume.
- **File**: `<pod name>.log`. Each apiserver pod writes its own file.
- **Rotation**: at 100 MB. The apiserver keeps at most 10 compressed rotated files, and none older than 30 days.
- **Lock**: each apiserver pod holds a lock of the file `<pod name>.lock` while it runs. An apiserver does not start
  when another process holds the lock of its audit file.
- **Clean-up**: at its start and then each hour, the apiserver removes the old files of the deleted pods. These are
  each file named `*.log`, each of its rotated files and each lock file, older than 30 days, whose lock no process
  holds. It keeps each file of a pod that holds its lock, also an old file.

The kubelet makes a `hostPath` folder for root, and the apiserver runs with no root rights. Thus an init container of
the apiserver gives the folder to the user of the apiserver first.

A node log shipper must collect this folder. The pipeline does not ship the events.

## Configuration

Configure the audit under `apiserver.audit`:

```yaml
apiserver:
  audit:
    logDir: /var/log/kube-accelerator-health-operator/audit
    maxSize: 100
    maxBackup: 10
    maxAge: 30
    compress: true
    policy:
      omitStages:
      - RequestReceived
      rules:
      - level: None
        nonResourceURLs: ["/healthz*", "/livez*", "/readyz*", "/metrics", "/version", "/openapi/*", "/api", "/api/*", "/apis", "/apis/*", "/preflight/*", "/incidents/validate"]
      - level: Metadata
        verbs: ["get", "list", "watch"]
      - level: Request
        verbs: ["create", "update", "patch", "delete", "deletecollection"]
      - level: Metadata
```

| Value | Flag | Description |
| --- | --- | --- |
| `logDir` | `--audit-log-path` | The folder of the audit files on the node. The file is `<pod name>.log`. |
| `maxSize` | `--audit-log-maxsize` | The largest size of an audit file in megabytes before its rotation. |
| `maxBackup` | `--audit-log-maxbackup` | The most rotated files that each apiserver pod keeps. |
| `maxAge` | `--audit-log-maxage` | The most days that an old audit file stays. |
| `compress` | `--audit-log-compress` | Compress the rotated files with gzip. |
| `policy` | `--audit-policy-file` | The `omitStages` and the `rules` of a `Policy` of `audit.k8s.io/v1`. |

Give `logDir` a folder that holds only the audit files of one release. Never use `/var/log` itself, or a folder of
another program. The init container gives the folder to the user of the apiserver. The clean-up cannot tell the
`*.log` files of another program from the files of a deleted pod. Thus it removes each such file older than `maxAge`
days that no apiserver lock holds, with its rotated files and its lock file.

### Remove the Events of the Calls

A rule with the level `None` and the verb `report` removes the events of the gRPC calls. Put it before the other
rules:

```yaml
rules:
- level: None
  verbs: ["report"]
```

### Keep the Body of the Calls

The default policy gives the calls the level `Metadata`. To keep the incidents of each call, give the verb `report`
the level `Request`:

```yaml
rules:
- level: Request
  verbs: ["report"]
```

## Security Considerations

- The events never hold a token.
- At the level `Request`, the events hold the incidents of each call. Treat the files as sensitive.
- Keep the folder on the node readable only by root and the apiserver.

## Operations

### Check That the Audit Works

```bash
kubectl -n kube-accelerator-health-operator get pods -l app.kubernetes.io/component=apiserver -o wide
```

Then read the file `<pod name>.log` in the folder of the audit on the node of the pod.

### Collect and Keep the Logs

Configure your node log shipper to read the folder `/var/log/kube-accelerator-health-operator/audit`: the live files
`*.log` and the rotated files `*.log.gz`, but not the files `*.lock`. The rotation compresses the rotated files by
default, as `<pod>-<time>.log.gz`. Make the shipper read the compressed files that it finds after a restart, or set
`apiserver.audit.compress` to `false`.

`maxBackup` and `maxAge` are two separate limits. The rotation removes the oldest rotated file when a pod has more than
`maxBackup` of them, whatever their age. It also removes each rotated file older than `maxAge` days. Thus a busy
apiserver can remove a rotated file on the day of its rotation. Size `maxSize` and `maxBackup` for the peak output of
one pod during the longest outage of the shipper.

### Remove the Folder After an Uninstall

The uninstall leaves the folder on each node of an apiserver pod. Ship the files that you need, then remove the folder.
See [Uninstall the Chart](configuration/README.md#uninstall-the-chart).

## Troubleshooting

- **No file**: check that the init container of the apiserver ran, and that the folder exists on the node.
- **The apiserver stops with `another process writes the audit file`**: two pods have one audit file. Give each
  release a `logDir` of its own.
- **No event of the calls**: check that the policy has no rule with the level `None` for the verb `report`.
- **Large files**: lower the level of the verb `report` to `Metadata`, or remove the events of the calls.
