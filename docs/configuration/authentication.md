# Authentication Configuration

This document tells who can call the incident gRPC API of the apiserver, and about which node. It also describes the
`NetworkPolicy` of the chart.

## Callers of the Incident gRPC API

```yaml
apiserver:
  grpc:
    tokenAudience: incident-service.accelerator-health.node.x-k8s.io
```

The authentication and the authorization always run. They fail closed: an error of a review refuses the call.

### The Token

Each caller sends the bearer token of a service account in the gRPC metadata `authorization`:

- The token must be a projected token of a pod, for the audience of `apiserver.grpc.tokenAudience`.
- The apiserver checks the token with a `TokenReview` of the kube-apiserver.
- The token must name a pod and its node. A token of the TokenRequest API with no pod gets `PERMISSION_DENIED`.
- The agent of the call is the service account of the token, as `namespace/name`.

The apiserver never logs a token. It keeps an accepted token for 2 minutes. The calls of one token that the cache does
not have share one `TokenReview`. After an error of the kube-apiserver that can go away, it tries the `TokenReview`
again for up to 8 seconds. Then the reply is `UNAVAILABLE`.

### The Roles

The authorization asks a `SubjectAccessReview` for the verb `report` on a subresource of `incidents`, in the namespace
of the release. The calls of one user and one subresource that the cache does not have share one review. The chart has
a `Role` for each subresource:

| Role | Subresource | The caller can report |
| --- | --- | --- |
| `reporter-incidents-info` | `incidents/self-info` | The `INFO` incidents of the node of its token. |
| `reporter-incidents-all` | `incidents/self-all` | Each incident of the node of its token. |
| `admin-incidents-all` | `incidents/any-all` | Each incident of each node. |

The chart binds only the ServiceAccount `node-agent`, to `reporter-incidents-info`. Bind each agent with a
`RoleBinding` in the namespace of the release. The `RoleBinding` can name a service account of another namespace:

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

### The Node of a Call

The node of a call is the node of the pod of the token. A caller with `admin-incidents-all` names the node of each
call in the gRPC metadata key `accelerator-health-node`, also its own node. When it names no node, the reply is
`INVALID_ARGUMENT`, unless `reporter-incidents-all` or `reporter-incidents-info` allows the call. Any other caller that
names another node gets `PERMISSION_DENIED`. Use `admin-incidents-all` only for a central agent that checks many nodes
from outside of them.

### The Per-caller Rule

The apiserver applies these checks to each call, in this order:

1. The token has the form of a JWS, with at most 8,192 bytes.
2. The `TokenReview` accepts the token for the audience.
3. The token names a pod and its node.
4. A `Role` allows the subresource of the call.
5. With `self-info`, each incident of the call has the status `INFO`.

### Metrics

| Metric | Description |
| --- | --- |
| `accelerator_health_grpc_auth_decisions_total` | The calls that the authorization allowed, by subresource. |
| `accelerator_health_grpc_auth_refusals_total` | The calls that the authentication or the authorization refused, by gRPC code. |
| `accelerator_health_grpc_token_cache_requests_total` | The reads of the cache of the token results. |

The alert `AcceleratorHealthCredentialAbuseSuspected` fires when the refusals continue for 10 minutes.

## TLS

The incident gRPC API serves only TLS, with the certificate of `apiserver.tls.secretName`. A caller checks the
certificate with the CA in the key `ca.crt` of the ConfigMap `apiserver-ca`. The ConfigMap is in the namespace of the
release. Copy it to the namespace of an agent, or mount the CA from a source of your own.

## The Node Socket

The node-agent serves the incident gRPC API on a unix socket of each node, with no authentication. Each pod with a
`hostPath` volume of the folder of the socket can report the incidents of its node. The node-agent then calls the
apiserver with its own token:

- With `nodeAgent.incidentRelay.infoOnly: true`, the default, each relayed incident has the status `INFO`.
- To relay the status of each incident, bind the ServiceAccount `node-agent` to `reporter-incidents-all`, and set
  `infoOnly` to `false`.

Keep `hostPath` volumes for the namespaces that you trust: the Pod Security level `privileged`.

## Network Policy

The chart has a `NetworkPolicy` with the name of the release for each pod of its namespace:

- Each pod of the namespace of the release can call each port of these pods.
- Each source can call the secure port of the apiserver. The kube-apiserver calls the preflight webhook there, and in a
  database mode the API of the `Incident`s.
- Kubernetes always lets the kubelet probe the pods of its node.

A caller of another namespace needs a `NetworkPolicy` in the namespace of the release. This example lets the agents of
the namespace `monitoring` call the gRPC port:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: gpu-health-check
  namespace: kube-accelerator-health-operator
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/component: apiserver
  policyTypes:
  - Ingress
  ingress:
  - from:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: monitoring
    ports:
    - protocol: TCP
      port: 50051
```

Add the same kind of policy for Prometheus: the port `https-metrics` of the controller-manager, and the port
`metrics` of the node-agent.

## The Secure Port

The secure port of the apiserver uses the delegated authentication and authorization of a Kubernetes aggregated API
server. The kube-apiserver checks each request of the API of the `Incident`s, and the apiserver checks the delegated
identity with `SubjectAccessReview`s. A request on one object first gets a check with no name, for all the objects of
its resource. See [The API of the Incidents](../apiserver.md#the-api-of-the-incidents).

These paths need no authorization: `/healthz`, `/readyz`, `/livez`, `/preflight/mutate`, and `/incidents/validate` with
`--incident-webhook-enabled`. The kube-apiserver calls the webhooks with no credentials. A scrape of `/metrics` needs a token with the right of the
`ClusterRole` `<namespace>-metrics-reader`.
