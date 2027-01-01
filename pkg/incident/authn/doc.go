// Package authn authenticates the callers of the incident gRPC API of the apiserver.
//
// A caller sends the bearer token of a service account. The authentication first refuses no token or a malformed token,
// with no TokenReview: not a compact JWS of three base64url parts, or more than MaxTokenLength bytes. A TokenReview
// checks the audience of the token. The interceptor puts the Caller of the token in the context of the call.
//
// The check fails closed, and the log never has the token. A cache keeps an accepted token for 2 minutes, and a refused
// token for 30 seconds. The misses of one token share one review, with the timeout of its client. The review does not
// wait for the Retry-After of a 429. An error that can go away gives Unavailable (AUTH_BACKEND_UNAVAILABLE) at once:
// the caller tries again.
//
// The interceptors of the authentication and of the authorization count their refusals by the gRPC code of the reply.
package authn
