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
	// DeviceConfig is the file of the device kinds of the pod device mapper.
	DeviceConfig string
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

// TTLControllerConfiguration is the configuration of the TTL controller.
type TTLControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// IncidentTTL is the age at which the controller deletes an Incident.
	IncidentTTL time.Duration
}

// NodeConditionsControllerConfiguration is the configuration of the node condition controller.
type NodeConditionsControllerConfiguration struct {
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
}

// ControllerManagerConfiguration is the configuration of each controller of the controller-manager.
// Kubernetes: pkg/controller/apis/config/types.go: KubeControllerManagerConfiguration
type ControllerManagerConfiguration struct {
	// Quarantine is the configuration of the quarantine controller.
	Quarantine QuarantineControllerConfiguration
	// Drainer is the configuration of the drainer.
	Drainer DrainerControllerConfiguration
	// Remediation is the configuration of the remediation controller.
	Remediation RemediationControllerConfiguration
	// Lifecycle is the configuration of the lifecycle controller.
	Lifecycle LifecycleControllerConfiguration
	// TTL is the configuration of the TTL controller.
	TTL TTLControllerConfiguration
	// NodeConditions is the configuration of the node condition controller.
	NodeConditions NodeConditionsControllerConfiguration
	// Incident is the configuration of the incident controller.
	Incident IncidentControllerConfiguration
}
