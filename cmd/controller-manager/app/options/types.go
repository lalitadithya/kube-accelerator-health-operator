package options

import (
	"time"

	tracingapi "k8s.io/component-base/tracing/api/v1"
)

// defaultConcurrentReconciles is the default number of the reconciles that a controller runs at the same time.
const defaultConcurrentReconciles = 16

// defaultCacheSyncTimeout is the default longest wait for an informer to sync: the default of controller-runtime.
const defaultCacheSyncTimeout = 2 * time.Minute

// inClusterNamespaceFile holds the namespace of the pod, next to the token of the service account of the pod.
const inClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// completedOptions is a private wrapper. It makes sure that Complete runs before Run.
type completedOptions struct {
	*Options

	// Tracing is the configuration of --tracing-config-file, or nil with no file.
	Tracing *tracingapi.TracingConfiguration
}

// minIncidentTTL is the shortest --incident-ttl. A shorter TTL can delete an Incident before the stages act on it.
const minIncidentTTL = time.Minute

// maxNewNodeBatchPeriod is the longest batch period of the new Nodes.
const maxNewNodeBatchPeriod = time.Hour

// The default times of the leader election: two renewals of a Lease read and write of 7.5 seconds each fit in 40s.
const (
	// defaultLeaseDuration is the time that a candidate waits after the last renewal of the leader.
	defaultLeaseDuration = 60 * time.Second
	// defaultRenewDeadline is the time in which the leader must renew its lease.
	defaultRenewDeadline = 40 * time.Second
	// defaultRetryPeriod is the time between two tries to get or renew the lease.
	defaultRetryPeriod = 5 * time.Second
)
