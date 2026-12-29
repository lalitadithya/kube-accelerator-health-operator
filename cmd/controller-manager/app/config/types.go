package config

import (
	"time"

	corev1 "k8s.io/api/core/v1"
)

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
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// NormalEventQPS is the most `Normal` Events that the controller writes each second.
	NormalEventQPS float32
}

// DrainerControllerConfiguration is the configuration of the drainer.
type DrainerControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// NormalEventQPS is the most `Normal` Events that the controller writes each second.
	NormalEventQPS float32
	// DeviceConfig is the YAML file of the DeviceConfiguration of the node-agent.
	DeviceConfig string
	// Namespace is the namespace of the DrainRequests.
	Namespace string
	// EvictionTimeout is the grace period of an eviction, and the time after it until a forced deletion.
	EvictionTimeout time.Duration
	// NotReadyTimeout is the time after which a drain of the whole node ignores a pod that is not ready.
	NotReadyTimeout time.Duration
}

// LogCollectorControllerConfiguration is the configuration of the logcollector controller.
type LogCollectorControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// NormalEventQPS is the most `Normal` Events that the controller writes each second.
	NormalEventQPS float32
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
	// NormalEventQPS is the most `Normal` Events that the controller writes each second.
	NormalEventQPS float32
	// CoolDown is the longest wait for the impacts of an entity to resolve after the success of its RemediationRequest.
	CoolDown time.Duration
	// ActionPriority is the order of the recovery actions in a merged ladder, the first action first.
	ActionPriority []string
}

// ValidationControllerConfiguration is the configuration of the validation controller.
type ValidationControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
	// TestNamespace is the namespace of the test objects of the validation tests.
	TestNamespace string
}

// NewNodeControllerConfiguration is the configuration of the newnode controller.
type NewNodeControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// GateTaint is the taint that the kubelet sets on a new Node, or nil.
	GateTaint *corev1.Taint
	// BatchPeriod is the time that a batch of new Nodes collects nodes, or 0 for a batch of one Node.
	BatchPeriod time.Duration
	// ReadinessConfig is the YAML file of the ReadinessConfiguration of the new Nodes, or empty for no criterion.
	ReadinessConfig string
}

// NewNodeGateControllerConfiguration is the configuration of the newnodegate controller.
type NewNodeGateControllerConfiguration struct {
	// Client is the rate limit of the client of the controller.
	Client ClientConfiguration
	// ConcurrentReconciles is the number of passes that the controller runs at the same time.
	ConcurrentReconciles int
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
	// NodeConditions turns on the conditions of the entry types of the Incidents on their Nodes.
	NodeConditions bool
	// NodeStateLabel turns on the state label of the pipeline on the Nodes of the Incidents.
	NodeStateLabel bool
}
