package options

import (
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/featuregate"
	logsapi "k8s.io/component-base/logs/api/v1"
)

// Options holds the options of the node-agent.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions
type Options struct {
	// Logs is the configuration of the logs.
	Logs *logsapi.LoggingConfiguration

	// FeatureGate holds the feature gates of the node-agent. It has only the logging gates of component-base.
	FeatureGate featuregate.MutableVersionedFeatureGate

	// Kubeconfig is the kubeconfig file of the cluster, or empty for the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS is the QPS of the client of the API server.
	KubeAPIQPS float32
	// KubeAPIBurst is the burst of the client of the API server.
	KubeAPIBurst int
	// NodeName is the name of the node of the node-agent.
	NodeName string
	// DeviceConfig is the YAML file of the DeviceConfiguration.
	DeviceConfig string

	// KubeletHost is the host of the kubelet, such as the IP address of the node.
	KubeletHost string

	// IncidentRelaySocket is the unix socket of the incident relay.
	IncidentRelaySocket string
	// IncidentRelayInfoOnly sets the status of each relayed incident to INFO.
	IncidentRelayInfoOnly bool
	// IncidentServiceAddress is the address of the incident gRPC API of the apiserver, as host:port.
	IncidentServiceAddress string
	// IncidentServiceCAFile is the CA file of the certificate of the incident gRPC API.
	IncidentServiceCAFile string
	// IncidentServiceTokenFile is the token file of the node-agent for the incident gRPC API.
	IncidentServiceTokenFile string

	// MetricsBindAddress is the address of the metrics endpoint. 0 disables it.
	MetricsBindAddress string
	// HealthProbeBindAddress is the address of the /healthz and /readyz endpoints. 0 disables them.
	HealthProbeBindAddress string
}

// NewOptions returns the Options with the default values: the QPS and the burst of client-go.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: NewKubeControllerManagerOptions
// NVSentinel: pod-device-mapper/main.go: defaultMetricsPort
func NewOptions() *Options {
	featureGate := featuregate.NewFeatureGate()
	utilruntime.Must(logsapi.AddFeatureGates(featureGate))

	return &Options{
		Logs:                   logsapi.NewLoggingConfiguration(),
		FeatureGate:            featureGate,
		KubeAPIQPS:             5,
		KubeAPIBurst:           10,
		IncidentRelayInfoOnly:  true,
		MetricsBindAddress:     ":2112",
		HealthProbeBindAddress: ":8081",
	}
}

// Flags returns the flags of the node-agent in named flag sets.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions.Flags
// NVSentinel: pod-device-mapper/main.go: kubeconfigPath
// NVSentinel: pod-device-mapper/main.go: configPath
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: kubeletHostEnvVar
func (o *Options) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	o.FeatureGate.AddFlag(fs)
	fs.StringVar(
		&o.Kubeconfig,
		"kubeconfig",
		o.Kubeconfig,
		"Set the path of the kubeconfig file; with no path, use the in-cluster configuration.",
	)
	fs.Float32Var(&o.KubeAPIQPS, "kube-api-qps", o.KubeAPIQPS, "Set the QPS of the client of the API server.")
	fs.IntVar(&o.KubeAPIBurst, "kube-api-burst", o.KubeAPIBurst, "Set the burst of the client of the API server.")
	fs.StringVar(&o.NodeName, "node-name", o.NodeName, "Set the name of the node of the node-agent.")
	fs.StringVar(&o.DeviceConfig, "device-config", o.DeviceConfig, "Set the YAML file of the DeviceConfiguration.")

	fss.FlagSet("kubelet").StringVar(
		&o.KubeletHost,
		"kubelet-host",
		o.KubeletHost,
		"Set the host of the kubelet, such as the IP address of the node.",
	)

	fs = fss.FlagSet("incident relay")
	fs.StringVar(
		&o.IncidentRelaySocket,
		"incident-relay-socket",
		o.IncidentRelaySocket,
		"Set the unix socket of the incident relay.",
	)
	fs.BoolVar(
		&o.IncidentRelayInfoOnly,
		"incident-relay-info-only",
		o.IncidentRelayInfoOnly,
		"Set the status of each relayed incident to INFO.",
	)
	fs.StringVar(
		&o.IncidentServiceAddress,
		"incident-service-address",
		o.IncidentServiceAddress,
		"Set the address of the incident gRPC API of the apiserver, as host:port.",
	)
	fs.StringVar(
		&o.IncidentServiceCAFile,
		"incident-service-ca-file",
		o.IncidentServiceCAFile,
		"Set the CA file of the certificate of the incident gRPC API.",
	)
	fs.StringVar(
		&o.IncidentServiceTokenFile,
		"incident-service-token-file",
		o.IncidentServiceTokenFile,
		"Set the token file of the node-agent for the incident gRPC API.",
	)

	fs = fss.FlagSet("serving")
	fs.StringVar(
		&o.MetricsBindAddress,
		"metrics-bind-address",
		o.MetricsBindAddress,
		"Set the address of the metrics endpoint, such as :2112; 0 turns it off.",
	)
	fs.StringVar(
		&o.HealthProbeBindAddress,
		"health-probe-bind-address",
		o.HealthProbeBindAddress,
		"Set the address of the /healthz and /readyz endpoints, such as :8081; 0 turns them off.",
	)

	logsapi.AddFlags(o.Logs, fss.FlagSet("logs"))

	return fss
}
