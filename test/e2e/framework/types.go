package framework

import (
	"time"

	corev1 "k8s.io/api/core/v1"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

const (
	// DefaultContext is the kubeconfig context of the cluster of the development environment.
	DefaultContext = "kind-accelerator-health"

	// ContextEnv is the environment variable that selects another kubeconfig context.
	ContextEnv = "E2E_KUBE_CONTEXT"

	// FieldOwner is the field manager of the writes of the tests.
	FieldOwner = "e2e"

	// Timeout is the longest wait for a result.
	// NVSentinel: tests/helpers/kube.go: EventuallyWaitTimeout
	Timeout = 10 * time.Minute

	// Interval is the time between two checks of a wait.
	// NVSentinel: tests/helpers/kube.go: WaitInterval
	Interval = 500 * time.Millisecond

	// NeverTimeout is the time that a check waits for a result that must not occur.
	// NVSentinel: tests/helpers/kube.go: NeverWaitTimeout
	NeverTimeout = 10 * time.Second

	// transientWait is the wait before the next try of a write after a transient error of the API server.
	transientWait = 2 * time.Second

	// transientTries is the number of the tries of a write: with transientWait, the retries take 10 seconds in all.
	transientTries = 6

	// kwokPodsTimeout is the longest wait of the setup until each kube-system pod on a KWOK node is Running.
	kwokPodsTimeout = 30 * time.Second

	// KWOKNodesEnv is the environment variable with the number of KWOK nodes, as in the Tiltfile.
	KWOKNodesEnv = "E2E_KWOK_NODES"

	// DefaultKWOKNodes is the default number of KWOK nodes.
	DefaultKWOKNodes = 10

	// IncidentsEnv is the variable of the Tiltfile with the storage of the Incidents: crd, mongodb or postgresql.
	IncidentsEnv = "INCIDENTS_STORAGE"

	// HistoryEnv is the variable of the Tiltfile with the storage of the IncidentReports, by default that of IncidentsEnv.
	HistoryEnv = "HISTORY_STORAGE"

	// APIServer is the Deployment of the apiserver.
	APIServer = "apiserver"

	// APIService is the APIService of the apiserver.
	APIService = "v1alpha1.api.accelerator-health.node.x-k8s.io"

	// apiServerURLFlag starts the flag of the controllers that read and write the Incidents in the apiserver.
	apiServerURLFlag = "--apiserver-url="

	// incidentsDatabaseFlag is the flag of the apiserver that keeps the Incidents in its database.
	incidentsDatabaseFlag = "--incidents-storage=database"

	// historyDatabaseFlag is the flag of the apiserver that keeps the IncidentReports in its database.
	historyDatabaseFlag = "--history-storage=database"
)

// EnvironmentHint tells how to start the environment of the tests, for the message of a failed setup.
const EnvironmentHint = "start the environment with \"make e2e-env\" (Tilt with E2E=1), or set " + ContextEnv +
	", " + IncidentsEnv + " and " + HistoryEnv + "; for a database, deploy the chart with the value " +
	"apiserver.mongodb.enabled or apiserver.postgresql.enabled"

// ControllerManager is the Deployment of the controller-manager in the chart.
const ControllerManager = "controller-manager"

// The GPUs of the real nodes: the simulated GPUs of the example DRA driver.
const (
	// GPU is the device kind of a GPU in an incident: the component kind, in lowercase letters.
	GPU = "gpu"

	// GPUDeviceClass is the DeviceClass of the GPUs of the example DRA driver.
	GPUDeviceClass = "gpu.example.com"

	// GPUDriver is the DRA driver of the GPUs, which is the key of the GPUs in the annotation of the node-agent.
	GPUDriver = "gpu.example.com"

	// ComponentReset is the action that resets a device.
	ComponentReset = "COMPONENT_RESET"

	// gpuClaim is the name of the ResourceClaimTemplate of [Framework.CreateGPUPods], and of its request.
	gpuClaim = "gpu"
)

// The defaults of [NewIncident]: a GPU that fell off the bus, and a reboot.
const (
	// DefaultReason is the reason of a GPU that fell off the bus.
	DefaultReason = "DeviceFellOffBus"
	// DefaultAction is the reboot of the node.
	DefaultAction = "REBOOT"
)

// Agent is the agent of the reports of the tests: namespace/name of AgentServiceAccount.
const Agent = sharedtypes.ReleaseNamespace + "/" + AgentServiceAccount

// reportPageSize is the size of a page of a list of the IncidentReports: the apiserver refuses a list with no limit.
const reportPageSize = 500

// apiserverSelector selects the pods of the apiserver, which serve the incident gRPC API.
const apiserverSelector = "app.kubernetes.io/component=apiserver"

const (
	// AgentServiceAccount is the service account of the test reports in the release namespace, with admin-incidents-all.
	AgentServiceAccount = "e2e-incident-reporter"

	// AgentPod is the pause pod of AgentServiceAccount in the release namespace: the token of the reports binds to it.
	AgentPod = "e2e-incident-reporter"

	// caConfigMap is the ConfigMap of the chart with the CA bundle of the certificate of the apiserver.
	caConfigMap = "apiserver-ca"

	// serverName is the DNS name of the certificate of the apiserver, which the address of a port forward lacks.
	serverName = "apiserver." + sharedtypes.ReleaseNamespace + ".svc"

	// tokenLifetime is the lifetime of the token of the reports.
	tokenLifetime = time.Hour

	// tokenMargin is the time before the expiry of the token when the client gets a new token.
	tokenMargin = 5 * time.Minute

	// reportTries is the number of the tries of a call that gets Unavailable: a lost race, or a pod that went.
	reportTries = 5

	// reportBackoff is the wait before the second try of a call; each next wait is two times longer.
	reportBackoff = 100 * time.Millisecond
)

// The fake nodes of KWOK, from kwok/node.yaml.
const (
	// KWOKLabel is the label that marks the KWOK nodes.
	KWOKLabel = "type"
	// KWOKLabelValue is the value of KWOKLabel on a KWOK node.
	KWOKLabelValue = "kwok"
	// KWOKTaintKey is the key of the taint that keeps the DaemonSets of the environment off the KWOK nodes.
	KWOKTaintKey = "kwok.x-k8s.io/node"
	// KWOKNodePrefix is the prefix of the names of the KWOK nodes.
	KWOKNodePrefix = "kwok-node-"

	// kwokNamespace is the namespace of the KWOK controller.
	kwokNamespace = "kube-system"
	// kwokController is the Deployment of the KWOK controller.
	kwokController = "kwok-controller"
)

// TestLabelPrefix is the prefix of the node labels of the tests. The cleanup of a node removes each label with it.
const TestLabelPrefix = "e2e.accelerator-health.node.x-k8s.io/"

// PauseImage is the image of the pods of the tests: the pause image, which stops at once on SIGTERM.
//
//renovate:datasource=docker depName=registry.k8s.io/pause
const PauseImage = "registry.k8s.io/pause:3.10@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a"

// PodOptions change the pods of [Framework.CreatePods].
type PodOptions struct {
	// Labels are the labels of each pod.
	Labels map[string]string

	// Finalizers are the finalizers of each pod, which keep a deleted pod `Terminating`.
	Finalizers []string

	// Mutate changes each pod before its creation.
	Mutate func(*corev1.Pod)
}

// The label of the policies of the tests.
const (
	// PolicyLabel marks the policies of the tests, which [Framework.DeleteTestPolicies] deletes.
	PolicyLabel = TestLabelPrefix + "policy"
	// PolicyLabelValue is the value of PolicyLabel.
	PolicyLabelValue = "true"
)

// restartAnnotation is the annotation of the pod template that a restart changes, as kubectl rollout restart does.
const restartAnnotation = "kubectl.kubernetes.io/restartedAt"

// TestsConfigMap is the ConfigMap of the ValidationTests, which the Tiltfile creates and lists in the chart values.
const TestsConfigMap = "validation-tests"
