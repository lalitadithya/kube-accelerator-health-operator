// Package authz authorizes the authenticated callers of the incident gRPC API, and sets the node, agent and subresource
// of each call.
//
// The token must name a pod and its node. SubjectAccessReviews of the user and groups of the token ask for report on
// incidents/self-info, self-all or any-all in the namespace of the Roles. The node of the token needs self-all or
// any-all, or self-info for INFO only. Another node in the metadata key accelerator-health-node needs any-all. The
// agent is namespace/name of the service account.
//
// The checks fail closed. A cache keeps an allowed answer for 2 minutes, and a denied answer for 30 seconds. The misses
// of one key share one review, which does not wait for the Retry-After of a 429. An error that can go away gives
// Unavailable (AUTH_BACKEND_UNAVAILABLE) at once.
package authz
