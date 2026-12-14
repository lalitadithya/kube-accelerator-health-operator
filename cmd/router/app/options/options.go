// Package options contains flags and options for initializing the router.
package options

import (
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/featuregate"
	logsapi "k8s.io/component-base/logs/api/v1"

	serveroptions "github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server/options"
)

// ServerRunOptions runs a router.
type ServerRunOptions struct {
	SecureServing *serveroptions.SecureServingOptions

	Logs *logsapi.LoggingConfiguration

	// FeatureGate holds the feature gates of the router. Only the logging
	// gates of component-base are registered yet.
	FeatureGate featuregate.MutableVersionedFeatureGate

	// Kubeconfig is the kubeconfig file of the cluster that the router writes
	// the Incidents to. Empty uses the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS and KubeAPIBurst limit the requests of the router to the API
	// server.
	KubeAPIQPS   float32
	KubeAPIBurst int
}

// NewServerRunOptions creates a new ServerRunOptions object with default parameters
func NewServerRunOptions() *ServerRunOptions {
	featureGate := featuregate.NewFeatureGate()
	utilruntime.Must(logsapi.AddFeatureGates(featureGate))

	return &ServerRunOptions{
		SecureServing: serveroptions.NewSecureServingOptions(),
		Logs:          logsapi.NewLoggingConfiguration(),
		FeatureGate:   featureGate,
		KubeAPIQPS:    20,
		KubeAPIBurst:  30,
	}
}

// Flags returns flags for the router by section name
func (s *ServerRunOptions) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	s.FeatureGate.AddFlag(fs)
	fs.StringVar(&s.Kubeconfig, "kubeconfig", s.Kubeconfig,
		"Path to the kubeconfig file of the cluster that the router writes the Incidents to. "+
			"Empty uses the in-cluster configuration.")
	fs.Float32Var(&s.KubeAPIQPS, "kube-api-qps", s.KubeAPIQPS, "QPS to use while talking with the API server.")
	fs.IntVar(&s.KubeAPIBurst, "kube-api-burst", s.KubeAPIBurst, "Burst to use while talking with the API server.")

	s.SecureServing.AddFlags(fss.FlagSet("secure serving"))
	logsapi.AddFlags(s.Logs, fss.FlagSet("logs"))

	return fss
}
