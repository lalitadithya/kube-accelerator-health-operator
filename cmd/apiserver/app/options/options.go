// Package options holds the flags and the options of the apiserver.
package options

import (
	"time"

	"github.com/spf13/pflag"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/features"
	genericoptions "k8s.io/apiserver/pkg/server/options"
	utilcompatibility "k8s.io/apiserver/pkg/util/compatibility"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	cliflag "k8s.io/component-base/cli/flag"
	basecompatibility "k8s.io/component-base/compatibility"
	logsapi "k8s.io/component-base/logs/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/history"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

// defaultSecurePort is the port of the API. metrics-server uses it too: the
// firewall of some managed clusters lets the control plane reach the pods only
// on the ports 443 and 10250. A port below 1024 also needs a privilege.
const defaultSecurePort = 10250

// init adds the logging gates to the feature gate of k8s.io/apiserver, as
// kube-apiserver does. Thus --feature-gates sets the gates of the generic
// server and of the logs. It also turns off DetectCacheInconsistency by
// default. Its check lists the storage at an exact past revision, which the
// storage of the apiserver does not always serve.
func init() {
	utilruntime.Must(logsapi.AddFeatureGates(utilfeature.DefaultMutableFeatureGate))
	utilruntime.Must(utilfeature.DefaultMutableFeatureGate.OverrideDefault(features.DetectCacheInconsistency, false))
}

// ServerRunOptions holds the options of the apiserver: the options of an
// aggregated API server of k8s.io/apiserver, of the gRPC server of the
// incident service, and the logs.
type ServerRunOptions struct {
	// GenericServerRunOptions are the generic options of an API server, as
	// metrics-server has them: the limits of the requests, the shutdown
	// delay, the emulated version and the feature gates.
	GenericServerRunOptions *genericoptions.ServerRunOptions

	// RecommendedOptions are the options of an aggregated API server: the
	// secure port, and the delegated authentication and authorization.
	RecommendedOptions *genericoptions.RecommendedOptions

	Logs *logsapi.LoggingConfiguration

	// SQLitePath is the SQLite database file of the IncidentReports. With no
	// SQLitePath, the IncidentReports are in MongoDB.
	SQLitePath string

	// ServeIncidents serves the Incidents in the group of the apiserver, from
	// MongoDB. The watch cache of k8s.io/apiserver is always in front of
	// MongoDB.
	ServeIncidents bool

	// MongoDBURIFile is the file with the connection string of MongoDB, for
	// ServeIncidents and for the IncidentReports with no SQLitePath. The
	// string can hold credentials, so it comes from a file, for example a key
	// of a Secret, never from a flag.
	MongoDBURIFile string

	// MongoDBDatabase is the database of the apiserver in MongoDB.
	MongoDBDatabase string

	// MongoDBTimeout is the longest time of one operation on MongoDB, also of
	// a transaction with its retries.
	MongoDBTimeout time.Duration

	// GRPC holds the options of the gRPC server of the incident service.
	GRPC *options.SecureServingOptions

	// Kubeconfig is the kubeconfig file of the cluster where the incident
	// service writes the Incidents. An empty value uses the in-cluster
	// configuration.
	Kubeconfig string
	// KubeAPIQPS and KubeAPIBurst limit the requests of the incident service
	// to the kube-apiserver.
	KubeAPIQPS   float32
	KubeAPIBurst int

	// HistoryEnabled turns on the history: each replica writes the incidents
	// that the incident service accepts as IncidentReports.
	HistoryEnabled bool
	// History holds the options of the writer of the history.
	History history.Options
}

// defaultMongoDBTimeout is the default of MongoDBTimeout. A write waits for
// a majority of the replica set, and a transaction can run again after a
// conflict with another apiserver.
const defaultMongoDBTimeout = 10 * time.Second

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
	// The generic server reads nothing else from the cluster. The delegated
	// authentication and authorization make their own clients, and so does the
	// incident service. The apiserver connects only to the kube-apiserver and
	// to MongoDB, so it needs no egress selector.
	recommended.CoreAPI = nil
	recommended.EgressSelector = nil
	// Each request comes through the aggregator of the kube-apiserver, which
	// audits and traces it. Thus the apiserver has no audit and no tracing.
	recommended.Audit = nil
	recommended.Traces = nil
	// The kube-apiserver applies priority and fairness to a request before it
	// sends the request to the apiserver, as for metrics-server. The apiserver
	// only limits the requests in flight. It serves no profiles of the Go
	// runtime: no /debug/pprof and no /debug/flags. The features have no flags.
	recommended.Features.EnablePriorityAndFairness = false
	recommended.Features.EnableProfiling = false
	recommended.Features.EnableContentionProfiling = false
	recommended.SecureServing.BindPort = defaultSecurePort
	recommended.SecureServing.Required = true
	// The kube-apiserver calls an admission webhook with no credentials. The
	// authorization allows the path of the preflight webhook with no check, as
	// it allows the health paths.
	recommended.Authorization.AlwaysAllowPaths = append(recommended.Authorization.AlwaysAllowPaths, preflight.Path)

	return &ServerRunOptions{
		GenericServerRunOptions: genericoptions.NewServerRunOptionsForComponent(basecompatibility.DefaultKubeComponent,
			registry),
		RecommendedOptions: recommended,
		Logs:               logsapi.NewLoggingConfiguration(),
		MongoDBTimeout:     defaultMongoDBTimeout,
		GRPC:               options.NewSecureServingOptions(),
		KubeAPIQPS:         20,
		KubeAPIBurst:       30,
		HistoryEnabled:     true,
		History: history.Options{
			QueueSize: 1000,
			Workers:   4,
			// The timeout of a send of the gRPC sink of NVSentinel.
			// NVSentinel: platform-connectors/pkg/connectors/grpcsink/grpc_sink_connector.go: defaultRPCTimeout
			Timeout:   10 * time.Second,
			CacheSize: 4096,
		},
	}
}

// Flags returns the flags of the apiserver, in named sections.
// metrics-server: cmd/metrics-server/app/options/options.go: Options.Flags
func (s *ServerRunOptions) Flags() (fss cliflag.NamedFlagSets) {
	s.GenericServerRunOptions.AddUniversalFlags(fss.FlagSet("generic"))
	s.RecommendedOptions.SecureServing.AddFlags(fss.FlagSet("secure serving"))
	s.RecommendedOptions.Authentication.AddFlags(fss.FlagSet("authentication"))
	s.RecommendedOptions.Authorization.AddFlags(fss.FlagSet("authorization"))
	logsapi.AddFlags(s.Logs, fss.FlagSet("logs"))
	fss.FlagSet("reports").StringVar(&s.SQLitePath, "sqlite-path", s.SQLitePath,
		"The SQLite database file of the IncidentReports. One apiserver writes a file: two pods must not share it. "+
			"With no --sqlite-path, the apiserver keeps the reports in the MongoDB of the MongoDB flags, in the "+
			"collections incidentreports_objects and incidentreports_meta. The reports need exactly one of the two.")
	fss.FlagSet("incidents").BoolVar(&s.ServeIncidents, "serve-incidents", s.ServeIncidents,
		"Serve the Incidents and their status in the API group of the apiserver, with no aggregation: the apiserver "+
			"stores each Incident as a client writes it. The incident service then writes them there, and the "+
			"controllers use them with --incidents-from-apiserver. The apiserver "+
			"keeps the Incidents in the MongoDB of --mongodb-uri-file, in the database of --mongodb-database, behind "+
			"the watch cache of k8s.io/apiserver. MongoDB must be a replica set.")
	fss.FlagSet("mongodb").StringVar(&s.MongoDBURIFile, "mongodb-uri-file", s.MongoDBURIFile,
		"The file with the connection string of MongoDB, for example a key of a Secret, for --serve-incidents and "+
			"for the IncidentReports with no --sqlite-path. The connection string sets the hosts, the replica set, "+
			"the credentials, TLS and X.509. The apiserver sets the read and write concerns: majority, on the "+
			"primary.")
	fss.FlagSet("mongodb").StringVar(&s.MongoDBDatabase, "mongodb-database", s.MongoDBDatabase,
		"The database of the apiserver in MongoDB. The apiserver creates the collections <resource>_objects and "+
			"<resource>_meta of each resource that it keeps there.")
	fss.FlagSet("mongodb").DurationVar(&s.MongoDBTimeout, "mongodb-timeout", s.MongoDBTimeout,
		"The longest time of one operation on MongoDB, also of a transaction with its retries.")

	s.GRPC.AddFlags(fss.FlagSet("grpc serving"))
	s.addKubeFlags(fss.FlagSet("kubernetes"))
	s.addHistoryFlags(fss.FlagSet("history"))

	return fss
}

// addKubeFlags adds the flags of the client of the kube-apiserver to fs.
func (s *ServerRunOptions) addKubeFlags(fs *pflag.FlagSet) {
	fs.StringVar(&s.Kubeconfig, "kubeconfig", s.Kubeconfig,
		"Path to the kubeconfig file of the cluster where the incident service writes the Incidents. An empty "+
			"value uses the in-cluster configuration.")
	fs.Float32Var(&s.KubeAPIQPS, "kube-api-qps", s.KubeAPIQPS,
		"The QPS limit of the requests of the incident service to the kube-apiserver.")
	fs.IntVar(&s.KubeAPIBurst, "kube-api-burst", s.KubeAPIBurst,
		"The burst limit of the requests of the incident service to the kube-apiserver.")
}

// addHistoryFlags adds the flags of the history to fs.
func (s *ServerRunOptions) addHistoryFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&s.HistoryEnabled, "history-enabled", s.HistoryEnabled,
		"Write each incident that the incident service accepts as an IncidentReport, after the write of the "+
			"Incident of its node. The write is best effort: it never delays or changes the reply of the gRPC API.")
	fs.IntVar(&s.History.QueueSize, "history-queue-size", s.History.QueueSize,
		"The number of reports that wait for a write in each replica. The workers share the queue equally, and the "+
			"history drops a report that finds the queue of its worker full. It must be at least --history-workers.")
	fs.IntVar(&s.History.Workers, "history-workers", s.History.Workers,
		"The number of workers that write the reports. Each worker writes one report at a time, and each node has "+
			"one worker, so the storage gets the reports of a node in order.")
	fs.DurationVar(&s.History.Timeout, "history-timeout", s.History.Timeout,
		"The longest time of one write of a report. The history does not try a failed write again.")
	fs.IntVar(&s.History.CacheSize, "history-cache-size", s.History.CacheSize,
		"The number of hashes of reports that the storage has, which each replica keeps. The history writes no "+
			"report with a hash in the cache.")
}
