package testenv

import "time"

// The render of the RBAC of the chart.
const (
	// releaseName is the name of the release of the chart.
	releaseName = "kube-accelerator-health-operator"
	// managerServiceAccount is the ServiceAccount of the controller-manager.
	managerServiceAccount = "controller-manager"
	// nodeAgentServiceAccount is the ServiceAccount of the node-agent.
	nodeAgentServiceAccount = "node-agent"
	// tokenSeconds is the life of the tokens of the ServiceAccounts, in seconds: longer than a suite.
	tokenSeconds = 3600
	// bindingPollInterval is the time between two checks of a binding with the authorizer.
	bindingPollInterval = 20 * time.Millisecond
	// bindingTimeout is the longest wait for the authorizer to allow the role of a binding.
	bindingTimeout = time.Minute
)

// The kinds of the RBAC objects of the chart.
const (
	// clusterRoleBindingKind is the kind of a ClusterRoleBinding.
	clusterRoleBindingKind = "ClusterRoleBinding"
	// roleBindingKind is the kind of a RoleBinding.
	roleBindingKind = "RoleBinding"
)

// chartValues are the values of the render: a CA bundle and a Secret of the apiserver, and the reaper of the reports.
var chartValues = []string{
	"apiserver.tls.caBundle=unused",
	"apiserver.tls.secretName=unused",
	"apiserver.history.enabled=true",
	"apiserver.history.storage=crd",
}

// DefaultKubernetesVersion is the version of the envtest API server that Start uses when KUBEBUILDER_ASSETS is empty.
const DefaultKubernetesVersion = "1.37.0"

// The native PodGroups of Kubernetes, which the API server of envtest serves.
const (
	// nativePodGroupGate is the feature gate of the PodGroups and of the field schedulingGroup of a pod.
	nativePodGroupGate = "GenericWorkload"
	// nativePodGroupVersion is the API version of the PodGroups.
	nativePodGroupVersion = "scheduling.k8s.io/v1beta1"
)

// The answer of the server of BusyServer: a 429 of the flow control of the kube-apiserver.
const (
	// busyRetryAfter is the Retry-After of the answer, in seconds: longer than the deadline of a call.
	busyRetryAfter = "30"
	// tooManyRequests is the Status of the answer.
	tooManyRequests = `{"kind":"Status","apiVersion":"v1","status":"Failure",` +
		`"message":"Too many requests, please try again later.","reason":"TooManyRequests","code":429}`
)
