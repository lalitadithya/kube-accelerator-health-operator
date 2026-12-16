// Package options holds the flags and the options of the lifecycle
// controller.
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

// Options holds the options of the lifecycle controller.
type Options struct {
	Logs *logsapi.LoggingConfiguration

	// FeatureGate holds the feature gates of the lifecycle controller. It has
	// only the logging gates of component-base.
	FeatureGate featuregate.MutableVersionedFeatureGate

	// Kubeconfig is the kubeconfig file of the cluster of the nodes. An empty
	// value uses the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS and KubeAPIBurst limit the requests of the lifecycle
	// controller to the API server.
	KubeAPIQPS   float32
	KubeAPIBurst int

	// MetricsBindAddress is the address of the metrics endpoint. 0 disables
	// it.
	MetricsBindAddress string
	// HealthProbeBindAddress is the address of the /healthz and /readyz
	// endpoints. 0 disables them.
	HealthProbeBindAddress string

	// TestNamespace is the namespace where the validation controller creates
	// the resources of the tests. An empty value uses the namespace of the pod.
	TestNamespace string

	// WebhookServing holds the options of the webhook server of the admission
	// webhooks, such as the preflight webhook. The server runs on each replica,
	// not only on the leader.
	WebhookServing *WebhookServingOptions

	// LeaderElection lets one replica at a time run the controllers of the
	// lifecycle stage.
	LeaderElection componentbaseconfig.LeaderElectionConfiguration
}

// NewOptions returns the Options with the default values.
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
		WebhookServing:         NewWebhookServingOptions(),
		// The leader election has the defaults of the core components.
		LeaderElection: componentbaseconfig.LeaderElectionConfiguration{
			LeaderElect:   true,
			LeaseDuration: metav1.Duration{Duration: 15 * time.Second},
			RenewDeadline: metav1.Duration{Duration: 10 * time.Second},
			RetryPeriod:   metav1.Duration{Duration: 2 * time.Second},
			ResourceLock:  resourcelock.LeasesResourceLock,
			ResourceName:  "lifecycle",
		},
	}
}

// Flags returns the flags of the lifecycle controller, in named sections.
func (o *Options) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	o.FeatureGate.AddFlag(fs)
	fs.StringVar(&o.Kubeconfig, "kubeconfig", o.Kubeconfig,
		"Path to the kubeconfig file of the cluster of the nodes. An empty value uses the in-cluster configuration.")
	fs.Float32Var(&o.KubeAPIQPS, "kube-api-qps", o.KubeAPIQPS, "The QPS limit of the requests to the API server.")
	fs.IntVar(&o.KubeAPIBurst, "kube-api-burst", o.KubeAPIBurst, "The burst limit of the requests to the API server.")

	fs = fss.FlagSet("validation")
	fs.StringVar(&o.TestNamespace, "test-namespace", o.TestNamespace,
		"The namespace where the validation controller creates the resources of the validation tests: the Jobs, "+
			"the Pods and the custom resources of the test runners. An empty value uses the namespace of the pod.")

	fs = fss.FlagSet("serving")
	fs.StringVar(&o.MetricsBindAddress, "metrics-bind-address", o.MetricsBindAddress,
		"The address that the metrics endpoint binds to, such as :8080. 0 disables it.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", o.HealthProbeBindAddress,
		"The address that the /healthz and /readyz endpoints bind to, such as :8081. 0 disables them.")

	o.WebhookServing.AddFlags(fss.FlagSet("webhook serving"))
	componentbaseoptions.BindLeaderElectionFlags(&o.LeaderElection, fss.FlagSet("leader election"))
	logsapi.AddFlags(o.Logs, fss.FlagSet("logs"))

	return fss
}
