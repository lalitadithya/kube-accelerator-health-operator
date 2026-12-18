// Package options holds the flags and the options of the router.
package options

import (
	"time"

	"github.com/spf13/pflag"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	cliflag "k8s.io/component-base/cli/flag"
	componentbaseconfig "k8s.io/component-base/config"
	componentbaseoptions "k8s.io/component-base/config/options"
	"k8s.io/component-base/featuregate"
	logsapi "k8s.io/component-base/logs/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/history"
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
	// IncidentsFromAPIServer reads and writes the Incidents in the group of the
	// apiserver, in place of the CRD.
	IncidentsFromAPIServer bool

	// IncidentTTL is the age at which the TTL controller deletes an
	// Incident, whatever its status says.
	IncidentTTL time.Duration

	// LeaderElection lets one replica at a time run the TTL controller and the
	// node condition controller. Each replica serves the gRPC API.
	LeaderElection componentbaseconfig.LeaderElectionConfiguration

	// HistoryEnabled turns on the history: each replica sends the incidents
	// that it accepts to the apiserver, as IncidentReports.
	HistoryEnabled bool
	// History holds the options of the sender of the history.
	History history.Options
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
		HistoryEnabled: true,
		History: history.Options{
			// The history sends only the reports that the cache does not
			// have, so it needs fewer requests than the Incidents.
			QPS:       10,
			Burst:     20,
			QueueSize: 1000,
			Workers:   4,
			// The timeout of a send of the gRPC sink of NVSentinel.
			// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: defaultRPCTimeout
			Timeout:   10 * time.Second,
			CacheSize: 4096,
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
	fs.BoolVar(&s.IncidentsFromAPIServer, "incidents-from-apiserver", s.IncidentsFromAPIServer,
		"Read, write and watch the Incidents in the API group of the apiserver, in place of the CRD. The "+
			"apiserver must serve them: --serve-incidents. The client still connects to the API server.")

	s.SecureServing.AddFlags(fss.FlagSet("secure serving"))

	fs = fss.FlagSet("ttl controller")
	fs.DurationVar(&s.IncidentTTL, "incident-ttl", s.IncidentTTL,
		"The age at which the TTL controller deletes an Incident, whatever its status says. "+
			"It must be at least one minute.")

	componentbaseoptions.BindLeaderElectionFlags(&s.LeaderElection, fss.FlagSet("leader election"))
	s.addHistoryFlags(fss.FlagSet("history"))
	logsapi.AddFlags(s.Logs, fss.FlagSet("logs"))

	return fss
}

// addHistoryFlags adds the flags of the history to fs.
func (s *ServerRunOptions) addHistoryFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&s.HistoryEnabled, "history-enabled", s.HistoryEnabled,
		"Send each incident that the router accepts to the apiserver, as an IncidentReport, after the write of the "+
			"Incident of its node. The send is best effort: it never delays or changes the reply of the router.")
	fs.Float32Var(&s.History.QPS, "history-qps", s.History.QPS,
		"The QPS limit of the requests of the history to the API server. The history has its own client, so it "+
			"does not use the limit of the writes of the Incidents.")
	fs.IntVar(&s.History.Burst, "history-burst", s.History.Burst,
		"The burst limit of the requests of the history to the API server.")
	fs.IntVar(&s.History.QueueSize, "history-queue-size", s.History.QueueSize,
		"The number of reports that wait for a send in each replica. The workers share the queue equally, and the "+
			"router drops a report that finds the queue of its worker full. It must be at least --history-workers.")
	fs.IntVar(&s.History.Workers, "history-workers", s.History.Workers,
		"The number of workers that send the reports. Each worker sends one report at a time, and each node has "+
			"one worker, so the apiserver gets the reports of a node in order.")
	fs.DurationVar(&s.History.Timeout, "history-timeout", s.History.Timeout,
		"The longest time of one send of a report, with the wait for the QPS limit. The router does not try a "+
			"failed send again.")
	fs.IntVar(&s.History.CacheSize, "history-cache-size", s.History.CacheSize,
		"The number of hashes of reports that the apiserver has, which each replica keeps for 10 minutes. The router "+
			"sends no report with a hash in the cache.")
}
