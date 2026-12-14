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
}

// NewServerRunOptions creates a new ServerRunOptions object with default parameters
func NewServerRunOptions() *ServerRunOptions {
	featureGate := featuregate.NewFeatureGate()
	utilruntime.Must(logsapi.AddFeatureGates(featureGate))

	return &ServerRunOptions{
		SecureServing: serveroptions.NewSecureServingOptions(),
		Logs:          logsapi.NewLoggingConfiguration(),
		FeatureGate:   featureGate,
	}
}

// Flags returns flags for the router by section name
func (s *ServerRunOptions) Flags() (fss cliflag.NamedFlagSets) {
	s.FeatureGate.AddFlag(fss.FlagSet("generic"))
	s.SecureServing.AddFlags(fss.FlagSet("secure serving"))
	logsapi.AddFlags(s.Logs, fss.FlagSet("logs"))

	return fss
}
