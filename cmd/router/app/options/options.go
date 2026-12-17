// Package options holds the flags and the options of the router.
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

	serveroptions "github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server/options"
)

// ServerRunOptions holds the options of the router.
type ServerRunOptions struct {
	SecureServing *serveroptions.SecureServingOptions

	Logs *logsapi.LoggingConfiguration

	// FeatureGate holds the feature gates of the router. It has only the
	// logging gates of component-base.
	FeatureGate featuregate.MutableVersionedFeatureGate

	// Kubeconfig is the kubeconfig file of the cluster that the router writes
	// the Incidents to. An empty value uses the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS and KubeAPIBurst limit the requests of the router to the API
	// server.
	KubeAPIQPS   float32
	KubeAPIBurst int

	// IncidentTTL is the age at which the TTL controller deletes an
	// Incident, whatever its status says.
	IncidentTTL time.Duration

	// LeaderElection lets one replica at a time run the TTL controller and the
	// node condition controller. Each replica serves the gRPC API.
	LeaderElection componentbaseconfig.LeaderElectionConfiguration
}

// NewServerRunOptions returns the ServerRunOptions with the default values.
func NewServerRunOptions() *ServerRunOptions {
	featureGate := featuregate.NewFeatureGate()
	utilruntime.Must(logsapi.AddFeatureGates(featureGate))

	return &ServerRunOptions{
		SecureServing: serveroptions.NewSecureServingOptions(),
		Logs:          logsapi.NewLoggingConfiguration(),
		FeatureGate:   featureGate,
		KubeAPIQPS:    20,
		KubeAPIBurst:  30,
		// 14 days, as the default TTL of the maintenance requests of the
		// janitor of NVSentinel.
		// NVSentinel: janitor/main.go: parseFlags
		IncidentTTL: 14 * 24 * time.Hour,
		// The leader election has the defaults of the core components.
		LeaderElection: componentbaseconfig.LeaderElectionConfiguration{
			LeaderElect:   true,
			LeaseDuration: metav1.Duration{Duration: 15 * time.Second},
			RenewDeadline: metav1.Duration{Duration: 10 * time.Second},
			RetryPeriod:   metav1.Duration{Duration: 2 * time.Second},
			ResourceLock:  resourcelock.LeasesResourceLock,
			ResourceName:  "router",
		},
	}
}

// Flags returns the flags of the router, in named sections.
func (s *ServerRunOptions) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	s.FeatureGate.AddFlag(fs)
	fs.StringVar(&s.Kubeconfig, "kubeconfig", s.Kubeconfig,
		"Path to the kubeconfig file of the cluster that the router writes the Incidents to. "+
			"An empty value uses the in-cluster configuration.")
	fs.Float32Var(&s.KubeAPIQPS, "kube-api-qps", s.KubeAPIQPS, "The QPS limit of the requests to the API server.")
	fs.IntVar(&s.KubeAPIBurst, "kube-api-burst", s.KubeAPIBurst, "The burst limit of the requests to the API server.")

	s.SecureServing.AddFlags(fss.FlagSet("secure serving"))

	fs = fss.FlagSet("ttl controller")
	fs.DurationVar(&s.IncidentTTL, "incident-ttl", s.IncidentTTL,
		"The age at which the TTL controller deletes an Incident, whatever its status says. "+
			"It must be at least one minute.")

	componentbaseoptions.BindLeaderElectionFlags(&s.LeaderElection, fss.FlagSet("leader election"))
	logsapi.AddFlags(s.Logs, fss.FlagSet("logs"))

	return fss
}
