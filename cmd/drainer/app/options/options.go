// Package options contains flags and options for initializing the drainer.
package options

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	cliflag "k8s.io/component-base/cli/flag"
	componentbaseconfig "k8s.io/component-base/config"
	componentbaseoptions "k8s.io/component-base/config/options"
	"k8s.io/component-base/featuregate"
	logsapi "k8s.io/component-base/logs/api/v1"
)

// Options runs a drainer.
type Options struct {
	Logs *logsapi.LoggingConfiguration

	// FeatureGate holds the feature gates of the drainer. Only the logging
	// gates of component-base are registered yet.
	FeatureGate featuregate.MutableVersionedFeatureGate

	// Kubeconfig is the kubeconfig file of the cluster of the Incidents. Empty
	// uses the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS and KubeAPIBurst limit the requests of the drainer to the
	// API server.
	KubeAPIQPS   float32
	KubeAPIBurst int

	// MetricsBindAddress is the address of the metrics endpoint. 0 disables
	// it.
	MetricsBindAddress string
	// HealthProbeBindAddress is the address of the /healthz and /readyz
	// endpoints. 0 disables them.
	HealthProbeBindAddress string

	// LeaderElection lets one replica at a time run the drainer.
	LeaderElection componentbaseconfig.LeaderElectionConfiguration

	// RequeueBackoffBase is the first wait between two polls of a running
	// drain. The wait doubles up to two minutes, as in the node-drainer of
	// NVSentinel.
	RequeueBackoffBase time.Duration

	// DeviceConfig is the file of the device kinds of the pod device mapper,
	// as JSON. A partial drain reads it to find the pods of a failed device.
	// Empty drains the whole node for every failure.
	DeviceConfig string
}

// NewOptions creates a new Options object with default parameters
func NewOptions() *Options {
	featureGate := featuregate.NewFeatureGate()
	utilruntime.Must(logsapi.AddFeatureGates(featureGate))

	return &Options{
		Logs:                   logsapi.NewLoggingConfiguration(),
		FeatureGate:            featureGate,
		KubeAPIQPS:             20,
		KubeAPIBurst:           30,
		MetricsBindAddress:     ":8080",
		HealthProbeBindAddress: ":8081",
		RequeueBackoffBase:     10 * time.Second,
		// The defaults of the leader election of the core components.
		LeaderElection: componentbaseconfig.LeaderElectionConfiguration{
			LeaderElect:   true,
			LeaseDuration: metav1.Duration{Duration: 15 * time.Second},
			RenewDeadline: metav1.Duration{Duration: 10 * time.Second},
			RetryPeriod:   metav1.Duration{Duration: 2 * time.Second},
			ResourceLock:  resourcelock.LeasesResourceLock,
			ResourceName:  "drainer",
		},
	}
}

// Flags returns flags for the drainer by section name
func (o *Options) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	o.FeatureGate.AddFlag(fs)
	fs.StringVar(&o.Kubeconfig, "kubeconfig", o.Kubeconfig,
		"Path to the kubeconfig file of the cluster of the Incidents. Empty uses the in-cluster configuration.")
	fs.Float32Var(&o.KubeAPIQPS, "kube-api-qps", o.KubeAPIQPS, "QPS to use while talking with the API server.")
	fs.IntVar(&o.KubeAPIBurst, "kube-api-burst", o.KubeAPIBurst, "Burst to use while talking with the API server.")
	fs.DurationVar(&o.RequeueBackoffBase, "requeue-backoff-base", o.RequeueBackoffBase,
		"The first wait between two polls of a running drain. The wait doubles up to two minutes. "+
			"Its useful floor is the termination time of the pods.")
	fs.StringVar(&o.DeviceConfig, "device-config", o.DeviceConfig,
		"Path to the device kinds of the pod device mapper, as JSON. A drain for the failures of devices moves "+
			"only the pods of the failed devices, which the mapper records. Empty drains the whole node for every "+
			"failure.")

	fs = fss.FlagSet("serving")
	fs.StringVar(&o.MetricsBindAddress, "metrics-bind-address", o.MetricsBindAddress,
		"The address that the metrics endpoint binds to, such as :8080. 0 disables it.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", o.HealthProbeBindAddress,
		"The address that the /healthz and /readyz endpoints bind to, such as :8081. 0 disables them.")

	componentbaseoptions.BindLeaderElectionFlags(&o.LeaderElection, fss.FlagSet("leader election"))
	logsapi.AddFlags(o.Logs, fss.FlagSet("logs"))

	return fss
}
