package config

import "time"

// ClientConfiguration is the rate limit of the client of one controller.
type ClientConfiguration struct {
	// QPS is the number of requests that the client sends to the API server each second.
	QPS float32
	// Burst is the number of requests that the client can send at one time above QPS.
	Burst int
}

// QuarantineControllerConfiguration is the configuration of the quarantine controller.
type QuarantineControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
}

// DrainerControllerConfiguration is the configuration of the drainer.
type DrainerControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// DeviceConfig is the YAML file of the DeviceConfiguration of the node-agent.
	DeviceConfig string
	// Namespace is the namespace of the DrainRequests.
	Namespace string
}

// LogCollectorControllerConfiguration is the configuration of the logcollector controller.
type LogCollectorControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// PodFile is the YAML file of the pod that collects the logs of a node: a v1 Pod.
	PodFile string
	// Namespace is the namespace of the pods that collect the logs.
	Namespace string
}

// RemediationControllerConfiguration is the configuration of the remediation controller.
type RemediationControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// CoolDown is the longest wait for a failure to resolve after the success of its RemediationRequest.
	CoolDown time.Duration
	// ActionPriority is the order of the recovery actions in a merged ladder, the first action first.
	ActionPriority []string
}

// LifecycleControllerConfiguration is the configuration of the lifecycle controller.
type LifecycleControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// TestNamespace is the namespace of the resources of the validation tests.
	TestNamespace string
}

// PreflightControllerConfiguration is the configuration of the preflight controller.
type PreflightControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
}

// IncidentControllerConfiguration is the configuration of the incident controller.
type IncidentControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// IncidentTTL is the time with no activity before the delete of an Incident whose response is not paused.
	IncidentTTL time.Duration
}
