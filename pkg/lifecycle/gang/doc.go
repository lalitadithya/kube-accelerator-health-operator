// Package gang ports the gang coordination of the preflight of NVSentinel: the names of the gang ConfigMaps and the
// PodGroup lookups, which the webhook shares, and the preflight controller.
//
// The Preflight rule of a pod can have a gang discovery: native Kubernetes, or a PodGroup scheduler such as Volcano or
// KAI. The pod names its PodGroup, which gives the size of the gang. At admission, the webhook adds the gang volume,
// the gang variables and PreflightLabel, and records the rule, the PodGroup and the checks.
//
// A new gang pod with the label, or one that gets a new IP, queues its gang. A pass reads its gang pods, and the
// PodGroup with the account of the controller.
//
// The ConfigMap of the gang volume must have the name of the gang. The controller creates it with its label and the
// PodGroup as owner, so Kubernetes deletes it with its PodGroup. It applies the size and the peers only to a ConfigMap
// with this label and owner, with server-side apply and its UID. Another ConfigMap of the name, an absent PodGroup, two
// pods with other records, or a minCountExpr over the CEL cost limit is an error. The pass then tries again.
package gang
