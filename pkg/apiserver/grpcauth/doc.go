// Package grpcauth authenticates and authorizes the callers of the incident gRPC API of the apiserver.
//
// A caller sends the bearer token of a service account. A TokenReview checks the token for the audience of the
// apiserver, and must give that audience back. Thus the token of the kube-apiserver that each pod has, or a token for
// another service, does not work.
//
// Each caller must send the token of a scheduled pod, which names the node of the pod. A node-local caller reports
// for that node. A privileged caller in the allowlist must name the node in the metadata key accelerator-health-node.
// The authorization puts the node and the agent in the caller of the context. The agent is namespace/name of the
// service account, with at most 128 characters. Another username gets PermissionDenied.
//
// The checks fail closed, and the log never has the token. A cache keeps each accepted verdict for 2 minutes. A
// TokenReview tries again for up to 8 seconds after an error that can go away. Then the reply is Unavailable with the
// reason AUTH_BACKEND_UNAVAILABLE: an outage of the authentication.
//
// Each interceptor counts its refusals by the gRPC code of the reply, and the message gives the reason.
package grpcauth
