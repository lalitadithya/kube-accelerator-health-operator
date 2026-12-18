// Package options holds the flags and the options of the apiserver.
package options

import (
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	genericoptions "k8s.io/apiserver/pkg/server/options"
	utilcompatibility "k8s.io/apiserver/pkg/util/compatibility"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	cliflag "k8s.io/component-base/cli/flag"
	basecompatibility "k8s.io/component-base/compatibility"
	logsapi "k8s.io/component-base/logs/api/v1"
)

// defaultSecurePort is the port of the API. metrics-server uses it too: the
// firewall of some managed clusters lets the control plane reach the pods only
// on the ports 443 and 10250. A port below 1024 also needs a privilege.
const defaultSecurePort = 10250

// init adds the logging gates to the feature gate of k8s.io/apiserver, as
// kube-apiserver does. Thus --feature-gates sets the gates of the generic
// server and of the logs.
func init() {
	utilruntime.Must(logsapi.AddFeatureGates(utilfeature.DefaultMutableFeatureGate))
}

// ServerRunOptions holds the options of the apiserver: the options of an
// aggregated API server of k8s.io/apiserver, and the logs.
type ServerRunOptions struct {
	// GenericServerRunOptions are the generic options of an API server, as
	// metrics-server has them: the limits of the requests, the shutdown
	// delay, the emulated version and the feature gates.
	GenericServerRunOptions *genericoptions.ServerRunOptions

	// RecommendedOptions are the options of an aggregated API server: the
	// secure port, the delegated authentication and authorization, the audit,
	// the profiles of the Go runtime, and the traces.
	RecommendedOptions *genericoptions.RecommendedOptions

	Logs *logsapi.LoggingConfiguration

	// ServeIncidents serves the Incidents in the group of the apiserver, from
	// memory.
	ServeIncidents bool
}

// NewServerRunOptions returns the ServerRunOptions with the default values.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: NewWardleServerOptions
// metrics-server: cmd/metrics-server/app/options/options.go: NewOptions
func NewServerRunOptions() *ServerRunOptions {
	// The component kube has the version of k8s.io/apiserver and its feature
	// gate. --feature-gates and --emulated-version set it with no prefix.
	registry := basecompatibility.NewComponentGlobalsRegistry()
	utilruntime.Must(registry.Register(basecompatibility.DefaultKubeComponent,
		utilcompatibility.DefaultBuildEffectiveVersion(), utilfeature.DefaultMutableFeatureGate))

	recommended := genericoptions.NewRecommendedOptions("", nil)
	// The apiserver keeps the reports in its own store, not in etcd.
	recommended.Etcd = nil
	// The apiserver has no admission: its storage does all the checks of a new
	// report. Machines with their own role write the reports, and a report
	// does not change. Admission needs a client of the cluster, informers of
	// the webhook configurations and of the policies, and the rights to read
	// them. The kube-apiserver does not run admission for an aggregated API,
	// so no webhook and no policy applies to the reports.
	recommended.Admission = nil
	// The apiserver reads nothing else from the cluster. The delegated
	// authentication and authorization make their own clients. The apiserver
	// connects only to the kube-apiserver, so it needs no egress selector.
	recommended.CoreAPI = nil
	recommended.EgressSelector = nil
	// The kube-apiserver applies priority and fairness to a request before it
	// sends the request to the apiserver, as for metrics-server. The apiserver
	// only limits the requests in flight.
	recommended.Features.EnablePriorityAndFairness = false
	recommended.SecureServing.BindPort = defaultSecurePort
	recommended.SecureServing.Required = true

	return &ServerRunOptions{
		GenericServerRunOptions: genericoptions.NewServerRunOptionsForComponent(basecompatibility.DefaultKubeComponent,
			registry),
		RecommendedOptions: recommended,
		Logs:               logsapi.NewLoggingConfiguration(),
	}
}

// Flags returns the flags of the apiserver, in named sections.
// metrics-server: cmd/metrics-server/app/options/options.go: Options.Flags
func (s *ServerRunOptions) Flags() (fss cliflag.NamedFlagSets) {
	s.GenericServerRunOptions.AddUniversalFlags(fss.FlagSet("generic"))
	s.RecommendedOptions.SecureServing.AddFlags(fss.FlagSet("secure serving"))
	s.RecommendedOptions.Authentication.AddFlags(fss.FlagSet("authentication"))
	s.RecommendedOptions.Authorization.AddFlags(fss.FlagSet("authorization"))
	s.RecommendedOptions.Audit.AddFlags(fss.FlagSet("auditing"))
	s.RecommendedOptions.Features.AddFlags(fss.FlagSet("features"))
	s.RecommendedOptions.Traces.AddFlags(fss.FlagSet("traces"))
	logsapi.AddFlags(s.Logs, fss.FlagSet("logs"))
	fss.FlagSet("incidents").BoolVar(&s.ServeIncidents, "serve-incidents", s.ServeIncidents,
		"Serve the Incidents and their status in the API group of the apiserver, from memory, with no aggregation: "+
			"the apiserver stores each Incident as a client writes it. A restart loses them. The controllers use them "+
			"with --incidents-from-apiserver. This is a first step to the apiserver as the front door of the data.")

	return fss
}
