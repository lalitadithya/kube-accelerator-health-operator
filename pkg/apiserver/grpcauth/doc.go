// Package grpcauth authenticates and authorizes the callers of the incident gRPC API of the apiserver.
//
// A caller sends the bearer token of a service account. CheckToken first refuses no token or a malformed token. A
// malformed token is not a compact JWS of three base64url parts, or has more than MaxTokenLength (8192) bytes. A
// TokenReview checks the audience of the token.
//
// The token must name a pod and its node. SubjectAccessReviews of the user and groups of the token ask for report on
// incidents/self-info, self-all or any-all in the namespace of the Roles. The node of the token needs self-all or
// any-all, or self-info for INFO only. Another node in the metadata key accelerator-health-node needs any-all. The
// agent is namespace/name of the service account.
//
// The checks fail closed, and the log never has the token. A cache keeps an accepted token for 2 minutes, an allowed
// answer for allowedAnswerTTL (2 minutes), and a denial for deniedAnswerTTL (30 seconds). After an error that can go
// away, only a TokenReview tries again, for up to 8 seconds. Then the reply is Unavailable (AUTH_BACKEND_UNAVAILABLE).
//
// Each interceptor counts its refusals by the gRPC code of the reply, and the message gives the reason.
package grpcauth
