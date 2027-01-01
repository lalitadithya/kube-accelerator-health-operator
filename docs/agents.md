# Write an Agent

## Overview

An agent is a health check that reports the health of the entities of its node to the pipeline. The entities are the
node and its devices, such as GPUs. The pipeline has no agent of its own: your agents know your hardware.

An agent sends its incidents to the incident gRPC API of the apiserver. The apiserver writes them into the `Incident` of
the node, and the stages act on them.

### Why Do You Need This?

- **One API for each vendor**: a GPU check, a network check and a check of the system log all use the same API.
- **No Kubernetes rights**: an agent needs no right to write a Kubernetes object. It needs only the right to report.
- **One response for all checks**: the `PipelinePolicy` decides the response, not each agent.

## How It Works

1. The agent runs in a pod on the node that it checks, usually from a DaemonSet.
2. The pod mounts the CA of the apiserver, and a token of its service account for the API.
3. The agent calls `incident.IncidentServiceV1/Report` over TLS, with the token in the header `authorization`.
4. The token gives the agent and the node of the call: the service account and the node of the pod.
5. The apiserver checks the call, and writes the incidents. See [The apiserver](apiserver.md#how-it-works).

## Give the Agent the Right to Report

The chart has three `Role`s in the namespace of the release. Bind the service account of the agent to one of them with
a `RoleBinding` in this namespace:

| Role | The agent can report |
| --- | --- |
| `reporter-incidents-info` | Only `INFO` incidents, of the node of its pod. |
| `reporter-incidents-all` | All the incidents of the node of its pod. |
| `admin-incidents-all` | All the incidents of each node. The call names the node in the metadata key `accelerator-health-node`, also its own node. |

The `RoleBinding` can name a service account of another namespace:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: gpu-health-check
  namespace: kube-accelerator-health-operator
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: reporter-incidents-all
subjects:
- kind: ServiceAccount
  name: gpu-health-check
  namespace: monitoring
```

An agent of another namespace also needs a `NetworkPolicy` that lets it call the gRPC port. See
[Authentication](configuration/authentication.md).

## Mount the Token and the CA

The agent sends a token for the audience `incident-service.accelerator-health.node.x-k8s.io`, the chart value
`apiserver.grpc.tokenAudience`. The kubelet renews a projected token. Read the file again for each call:

```yaml
spec:
  serviceAccountName: gpu-health-check
  containers:
  - name: gpu-health-check
    image: registry.example.com/gpu-health-check:1.0
    volumeMounts:
    - name: incident-service
      mountPath: /var/run/incident-service
      readOnly: true
  volumes:
  - name: incident-service
    projected:
      sources:
      - serviceAccountToken:
          audience: incident-service.accelerator-health.node.x-k8s.io
          expirationSeconds: 3600
          path: token
      - configMap:
          name: apiserver-ca
          items:
          - key: ca.crt
            path: ca.crt
```

The ConfigMap `apiserver-ca` is in the namespace of the release. An agent in another namespace needs a copy of it.

## Send a Report

This Go client uses the package [`pkg/incident/models`](../pkg/incident/models), which `protoc` makes from
[`proto/v1/incident.proto`](../proto/v1/incident.proto). Clients in other languages use the same proto file:

```go
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// tokenFile sends the token of the file with each call, and reads the file again each time.
type tokenFile string

func (f tokenFile) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	token, err := os.ReadFile(string(f))
	if err != nil {
		return nil, err
	}

	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(token))}, nil
}

func (tokenFile) RequireTransportSecurity() bool { return true }

func main() {
	caBundle, err := os.ReadFile("/var/run/incident-service/ca.crt")
	if err != nil {
		panic(err)
	}

	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(caBundle)

	conn, err := grpc.NewClient(
		"apiserver.kube-accelerator-health-operator.svc:50051",
		grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})),
		grpc.WithPerRPCCredentials(tokenFile("/var/run/incident-service/token")),
	)
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	client := incidentv1.NewIncidentServiceV1Client(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err = client.Report(ctx, &incidentv1.Incidents{
		Version: 1,
		Incidents: []*incidentv1.Incident{{
			Reason: "GpuXidError",
			Status: incidentv1.IncidentStatus_CRITICAL,
			Impact: []*incidentv1.Impact{{
				Scope:         incidentv1.ScopeType_DEVICE,
				ComponentKind: "gpu",
				Identifier:    &incidentv1.Impact_Id{Id: "GPU-0"},
			}},
			RemediationLadder: []*incidentv1.RemediationStep{
				{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"},
				{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
			},
		}},
	})
	if err != nil {
		panic(err)
	}
}
```

Keep the default load balancer `pick_first` of gRPC. The apiserver closes a connection after 30 seconds with no call,
and after 10 minutes in all. gRPC opens a new connection for the next call.

## Report from the Socket of the Node

A check in a pod that has no token of its own can report through the node-agent. The node-agent serves the same API on
the unix socket `/var/run/accelerator-health/incident-service.sock` of each node:

- The check sends no token and no TLS. It dials `unix:///var/run/accelerator-health/incident-service.sock`.
- The node-agent calls the apiserver with its own token, for its own node.
- By default, the node-agent sets the status of each incident to `INFO`, so the pipeline does not act on it.

The preflight checks use this socket. See [The node-agent](node-agent.md#incident-relay).

## Report Rules

A call gives the full state of each reason that it names. Follow these rules, so that the pipeline gets a correct
state:

- **Report each entity of a reason**: in each call, report the status of each entity of each reason that the call names.
  Put the failed entities in a `CRITICAL` or `WARNING` incident, and the entities whose impacts resolve in a `RESOLVED`
  incident. The apiserver resolves each unresolved impact of the reason that the call does not list as a failure.
- **Keep your reasons**: use a fixed set of reasons, one for each class of failure that you check. Name a reason in each
  call while it has an unresolved impact. A call does not change the impacts of a reason that it does not name.
- **Send changes at once**: send a change as soon as you find it.
- **Send the full state again**: send all of your state again at a period of 5 minutes or more. Then a lost call does
  no harm.
- **Keep one ladder**: the ladder of a reason and an entity cannot change. Send the same ladder in each report.
- **Resolve an impact**: report the entity with the status `RESOLVED`. A later report of the failure makes the impact
  unresolved again, and the apiserver raises its `revision`. An agent does not send the revision.
- **Change the severity in two calls**: `CRITICAL` and `WARNING` unresolved impacts in two entries, such as
  `DeviceFailed` and `DeviceDegraded`. Neither severity replaces the other. To change the severity, resolve the impact
  in one call, and send the new severity in the next call. The two calls are not one change: between them, the pipeline
  can see the end of the failure.
- **Name a test when you cannot judge**: send `validation_tests` once. Then leave the entity out of each call: the
  impact stays unresolved until a passed test resolves it. The apiserver refuses a call with a `RESOLVED` of the entity.
- **Use INFO for information**: an incident that needs no remediation has the status `INFO`. An `INFO` incident or a
  dry run names no reason.
- **Retry by the code**: the code of a refused call tells if the same call can pass later:
  - `UNAVAILABLE`: send the call again with a backoff. A later try can pass, such as after a lost race.
  - `RESOURCE_EXHAUSTED`: send the call again later, with a longer backoff. A limit of the apiserver refused it.
  - `CANCELLED` or `DEADLINE_EXCEEDED`: send the call again, with a longer deadline.
  - `UNAUTHENTICATED`: correct the token, then send the call again.
  - `INTERNAL`: send the call again with your next periodic report. The apiserver has a fault, such as its rights.
  - `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `PERMISSION_DENIED` or `UNIMPLEMENTED`: do not send the same call again.
    It fails again until you correct it, or until the `Incident` or the rules of the apiserver change.
- **Send the whole call again**: a call that a check refuses writes nothing. But a call that fails with `UNAVAILABLE`
  and `failed to write the Incident`, or with `CANCELLED` or `DEADLINE_EXCEEDED`, can leave a part of its impacts in
  the `Incident`. The stages can act on that part. Send the whole call again: the apiserver applies only the changes
  that the `Incident` still needs.

## Test Your Agent

1. Turn on the history with the chart values `apiserver.history.enabled` and `apiserver.history.storage`. Use
   `database` with `apiserver.mongodb` or `apiserver.postgresql` on. For a short test in the CRD mode, `crd` also
   works. Then the incidentreport controller deletes each report one hour after its creation, so read the reports in
   that hour.
2. Send your incidents with `dry_run` set. The pipeline does not act on them.
3. Read the reports:

```bash
kubectl get incidentreports
kubectl get incidentreport <name> -o yaml
```

4. Send an incident with no `dry_run`, and read the `Incident` of the node. The `Incident` keeps the impact only when a
   rule of a `PipelinePolicy` selects its entry:

```bash
kubectl get incident <node> -o yaml
```

The [README](../README.md) demo has a test client that reports the incident of a node annotation. Its source is in
[`test/health-check-client`](../test/health-check-client).

## Troubleshoot a Refused Call

The status code and the message of the reply tell why the apiserver refused a call:

| Code | The message has | What to do |
| --- | --- | --- |
| `UNAUTHENTICATED` | `the request has no token` | Send the token of a service account in the header `authorization`, as `Bearer <token>`. |
| `UNAUTHENTICATED` | `the bearer token` | Send the token file as is: a compact JWS of three parts, with at most 8,192 bytes. |
| `UNAUTHENTICATED` | `token not authenticated` | Send a valid token. The kube-apiserver did not accept it. |
| `UNAUTHENTICATED` | `do not include the audience` | Send a token for the audience of the chart value `apiserver.grpc.tokenAudience`. |
| `PERMISSION_DENIED` | `is not a service account` | Send the token of a service account. |
| `PERMISSION_DENIED` | `has no pod` or `has no node` | Send the token of a pod, which names the pod and its node. |
| `PERMISSION_DENIED` | `may not report` | Bind the service account to a `Role` of the chart. |
| `PERMISSION_DENIED` | `may report only for the node` | Remove the metadata key `accelerator-health-node`, or bind the account to `admin-incidents-all`. |
| `PERMISSION_DENIED` | `allows only INFO incidents` | Bind the service account to `reporter-incidents-all`, or send `INFO`. |
| `INVALID_ARGUMENT` | `may report for each node` | Name the node of the call in the metadata key `accelerator-health-node`. |
| `INVALID_ARGUMENT` | `the metadata key accelerator-health-node` | Send one node name in this key. |
| `INVALID_ARGUMENT` | `the call has` | Send at most 10 incidents. Send the other incidents in more calls. |
| `INVALID_ARGUMENT` | `the incident has` and `impacts` | Send at most 10 impacts. Report the other entities in more calls. |
| `INVALID_ARGUMENT` | `the incident has` and `recovery steps`, `validation tests` or `measurements` | Send at most 16 recovery steps, 16 validation tests and 32 measurements in an incident. |
| `INVALID_ARGUMENT` | `the key of a measurement has` or `encoded bytes` | Send a key of at most 64 bytes, and a measurement of at most 4,096 bytes before its conversion. |
| `INVALID_ARGUMENT` | `the incident has no impact` | Name each entity of the incident in an impact. |
| `INVALID_ARGUMENT` | `needs a recovery step with an action` | Add a step with an action. Send an incident that needs no remediation as `INFO`. |
| `INVALID_ARGUMENT` | `gives no valid name to the requests of the step` | Use an action of letters, digits, `_`, `-` and `.`, which starts and ends with a letter or a digit. |
| `INVALID_ARGUMENT` | `has no device for a step on a device` | Send a step with the scope `DEVICE` only in an incident with no impact on the node. |
| `INVALID_ARGUMENT` | `a label names a group of nodes` | Name a device by its ID or its name, and the node by its name. |
| `INVALID_ARGUMENT` | `with the scope NODE has the component kind` | Give the node impact the component kind `node`. |
| `INVALID_ARGUMENT` | `with the scope NODE names the node` | Name the node of the call in the node impact. |
| `INVALID_ARGUMENT` | `with the scope DEVICE has a device kind` | Give the node the scope `NODE`. |
| `INVALID_ARGUMENT` | `names no device` | Set the ID or the name of the device. |
| `INVALID_ARGUMENT` | `the ID or the name of the` | Use only letters, digits, `.`, `_`, `:`, `-` and `/`, with no `..`. |
| `INVALID_ARGUMENT` | `twice` or `in two incidents` | Name each entity once for a reason. |
| `INVALID_ARGUMENT` | `has a second incident with the status` | Send one incident for each status of a reason. |
| `UNIMPLEMENTED` | `node groups are not implemented` | Report the nodes of the group in their own calls. |
| `RESOURCE_EXHAUSTED` | `has no request left` or `has no INFO request left` | Send the call again later. The primary limit counts the requests of each node. |
| `RESOURCE_EXHAUSTED` | `has no state change left` | Send the call again later. An impact can change its state 2 times in 5 minutes. |
| `RESOURCE_EXHAUSTED` | `its limit of calls in flight` | Send the call again later, with a backoff. The replica runs its most calls at one time. |
| `FAILED_PRECONDITION` | `the recovery ladder of the entity` and `is immutable` | Send the stored ladder of the impact. |
| `FAILED_PRECONDITION` | `which has validation tests` | Send no `RESOLVED` for the entity of an impact with tests. A passed test resolves it. |
| `FAILED_PRECONDITION` | `at most 8 impacts` | Send no new impact until the delete of the `Incident`. The `Incident` keeps its 8 impacts until its delete. |
| `FAILED_PRECONDITION` | `failed to apply the override rules` | Tell the operator to correct the override rule of the message. |
| `FAILED_PRECONDITION` | `after the override rules` | Tell the operator to correct the override rule. The rule makes the incident invalid. |
| `UNAVAILABLE` | `unavailable` | Send the call again with a backoff. The kube-apiserver did not answer a review, or its flow control refused the review with a `429`. The apiserver did not wait for the `Retry-After`. |
| `UNAVAILABLE` | `the Node does not exist` | Send the call again. The cache of the `Node`s of the apiserver does not have the node yet, or the node is gone. |
| `UNAVAILABLE` | `the kube-apiserver has too many requests` | Send the whole call again with a backoff. The flow control of the kube-apiserver refused a request of the write, and the apiserver did not wait for its `Retry-After`. |
| `UNAVAILABLE` | `failed to write the Incident` | Send the whole call again. Another write changed the `Incident`, or the kube-apiserver did not answer. A part of the call can be in the `Incident`. |
| `INTERNAL` | `token validation failed`, `the authorization failed` or `failed to write the Incident` | Tell the operator to check the rights of the apiserver. The kube-apiserver refused a review or a write of the apiserver. |
| `CANCELLED` or `DEADLINE_EXCEEDED` | `context` | The agent cancelled the call, or its deadline passed before the write. Send the call again, with a longer deadline. |

The [report rules](#report-rules) give the retry of each code.

A message of the validation starts with the reason of the incident, such as `incident "GpuXidError": `.

The log of the apiserver has a line `gRPC call` for each call that fails, with its code and its message. At the log
level 4, it also has a line for each call that succeeds.

## Related Documentation

- [Incident Data Model](incident-data-model.md) describes each field and its limits.
- [Authentication](configuration/authentication.md) describes the tokens, the `Role`s and the `NetworkPolicy`.
