package app

import (
	"time"

	ctrl "sigs.k8s.io/controller-runtime"

	nodeagentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeagent/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeagent/relay"
)

// serviceName is the name of the process in its logs, and in the user agent of its client.
const serviceName = "node-agent"

// gracefulShutdownTimeout is the longest wait for the reconciles in flight at shutdown.
const gracefulShutdownTimeout = 20 * time.Second

// period is the time between two reads of the kubelet.
// NVSentinel: pod-device-mapper/main.go: defaultPodDeviceMonitorPeriod
const period = 30 * time.Second

// kubeletPort is the port of the HTTPS endpoint of the kubelet.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: kubeSecurePort
const kubeletPort = "10250"

// tokenFile is the file of the token of the ServiceAccount of the pod, which the kubelet authenticates.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: bearerTokenPath
const tokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token" //nolint:gosec // a path, not a credential

// podResourcesSocket is the PodResources socket of the kubelet, in the directory that the chart mounts.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: podResourcesKubeletSocket
const podResourcesSocket = "/var/lib/kubelet/pod-resources/kubelet.sock"

// Config is the configuration of the node-agent: its manager, the parts of its controller, and the incident relay.
type Config struct {
	// Manager runs the controller, the metrics endpoint and the health endpoints.
	Manager ctrl.Manager

	// Source lists the pods of the kubelet, and queues them.
	Source *nodeagentcontroller.Source

	// PodDeviceMapper is the reconciler of the device annotation of a pod.
	PodDeviceMapper *nodeagentcontroller.PodDeviceMapper

	// Relay serves the incident gRPC API on the socket of the node, and relays each call to the apiserver.
	Relay *relay.Relay
}
