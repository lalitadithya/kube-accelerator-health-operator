// Package grpcauth authenticates and authorizes the callers of the incident gRPC API of the apiserver.
//
// A caller sends the bearer token of a service account. A TokenReview checks the token for the audience of the
// apiserver, and must give that audience back. Thus the token of the kube-apiserver that each pod has, or a token for
// another service, does not work.
//
// The pipeline can cordon, drain and reboot the node of an incident, so the authorization checks that node against the
// caller. Each caller must send the token of a scheduled pod, which names the node of the pod. A privileged caller in
// the allowlist may report for each node, and each other caller only for the node of its token.
//
// The checks fail closed, and the log never has the token. A cache keeps each accepted verdict for 2 minutes, so the
// token of a deleted pod works for that time. A TokenReview tries again for up to 8 seconds after an error that can go
// away. Then the reply is Unavailable with the reason AUTH_BACKEND_UNAVAILABLE, which marks an outage of the
// authentication.
//
// The metrics count the refusals by reason, because a gRPC code mixes reasons.
package grpcauth
