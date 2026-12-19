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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

// DefaultTokenAudience is the default audience of the tokens of the callers of the incident gRPC API. The chart has
// the same default, and the health check client of the development environment uses it.
const DefaultTokenAudience = "incident-service.accelerator-health.node.x-k8s.io"

// defaultTokenCacheSize is the default number of the verdicts of the TokenReviews that the apiserver keeps. The
// apiserver authenticates the callers of all the nodes, so the default is larger than the default of NVSentinel for
// the callers of one node.
const defaultTokenCacheSize = 16384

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
// incident service, and the logs. With --mongodb-uri-file, the apiserver is in
// the MongoDB mode: it serves the Incidents and the IncidentReports from
// MongoDB. Else it is in the CRD mode: the Incidents and the IncidentReports
// are custom resources, and the apiserver serves no API group.
type ServerRunOptions struct {
	// GenericServerRunOptions are the generic options of an API server, as
	// metrics-server has them: the limits of the requests, the shutdown
	// delay, the emulated version and the feature gates.
	GenericServerRunOptions *genericoptions.ServerRunOptions

	// RecommendedOptions are the options of an aggregated API server: the
	// secure port, and the delegated authentication and authorization.
	RecommendedOptions *genericoptions.RecommendedOptions

	Logs *logsapi.LoggingConfiguration

	// MongoDBURIFile is the file with the connection string of MongoDB. It
	// selects the MongoDB mode. The string can hold credentials, so it comes
	// from a file, for example a key of a Secret, never from a flag.
	MongoDBURIFile string

	// MongoDBDatabase is the database of the apiserver in MongoDB.
	MongoDBDatabase string

	// MongoDBTimeout is the longest time of one operation on MongoDB, also of
	// a transaction with its retries.
	MongoDBTimeout time.Duration

	// GRPC holds the options of the gRPC server of the incident service.
	GRPC *options.SecureServingOptions

	// Kubeconfig is the kubeconfig file of the cluster of the Nodes, and of
	// the custom resources in the CRD mode. An empty value uses the in-cluster
	// configuration.
	Kubeconfig string
	// KubeAPIQPS and KubeAPIBurst limit the requests of the incident service
	// to the kube-apiserver.
	KubeAPIQPS   float32
	KubeAPIBurst int

	// HistoryEnabled turns on the history: the incident service creates the
	// IncidentReports of the incidents that change an Incident.
	HistoryEnabled bool

	// TokenAudiences are the audiences of the tokens of the callers of the
	// incident gRPC API. A token must be for one of them.
	TokenAudiences []string
	// PrivilegedServiceAccounts are the service accounts that may report for
	// each node, as <namespace>:<name>, with the token of a scheduled pod.
	PrivilegedServiceAccounts []string
	// TokenCacheSize is the number of the verdicts of the TokenReviews that
	// the apiserver keeps.
	TokenCacheSize int

	// RequestLimits and StateLimits are the primary and the secondary rate
	// limits of the reports of each replica.
	RequestLimits grpcratelimit.RequestLimits
	StateLimits   grpcratelimit.StateLimits
}

// MongoDB reports whether the apiserver is in the MongoDB mode: it has the file
// of the connection string of MongoDB.
func (s *ServerRunOptions) MongoDB() bool {
	return s.MongoDBURIFile != ""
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
	// The apiserver keeps its resources in MongoDB, not in etcd.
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
		TokenAudiences:     []string{DefaultTokenAudience},
		TokenCacheSize:     defaultTokenCacheSize,
		RequestLimits:      grpcratelimit.DefaultRequestLimits,
		StateLimits:        grpcratelimit.DefaultStateLimits,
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
	fss.FlagSet("mongodb").StringVar(&s.MongoDBURIFile, "mongodb-uri-file", s.MongoDBURIFile,
		"The file with the connection string of MongoDB, for example a key of a Secret. It selects the MongoDB mode: "+
			"the apiserver serves the Incidents, their status and the IncidentReports in its API group, from MongoDB, "+
			"with the semantics of their CRDs. The Incidents are behind the watch cache of k8s.io/apiserver. The "+
			"incident service and the controllers with --incidents-from-apiserver use them there. With no file, the "+
			"Incidents and the IncidentReports are custom resources, and the apiserver serves no API group. The "+
			"connection string sets the hosts, the replica set, the credentials, TLS and X.509. MongoDB must be a "+
			"replica set. The apiserver sets the read and write concerns: majority, on the primary.")
	fss.FlagSet("mongodb").StringVar(&s.MongoDBDatabase, "mongodb-database", s.MongoDBDatabase,
		"The database of the apiserver in MongoDB. The apiserver creates the collections <resource>_objects and "+
			"<resource>_meta of each resource that it keeps there.")
	fss.FlagSet("mongodb").DurationVar(&s.MongoDBTimeout, "mongodb-timeout", s.MongoDBTimeout,
		"The longest time of one operation on MongoDB, also of a transaction with its retries.")

	s.GRPC.AddFlags(fss.FlagSet("grpc serving"))
	s.addAuthFlags(fss.FlagSet("grpc authentication"))
	s.addLimitFlags(fss.FlagSet("grpc rate limits"))
	s.addKubeFlags(fss.FlagSet("kubernetes"))
	s.addHistoryFlags(fss.FlagSet("history"))

	return fss
}

// addAuthFlags adds the flags of the authentication and of the authorization of the incident gRPC API to fs.
func (s *ServerRunOptions) addAuthFlags(fs *pflag.FlagSet) {
	fs.StringSliceVar(&s.TokenAudiences, "grpc-token-audiences", s.TokenAudiences,
		"The audiences of the tokens of the callers of the incident gRPC API. Each request needs the token of a service "+
			"account in the metadata authorization, as Bearer <token>. The apiserver checks the token with a "+
			"TokenReview, and the token must be for one of these audiences.")
	fs.StringSliceVar(&s.PrivilegedServiceAccounts, "grpc-privileged-service-accounts", s.PrivilegedServiceAccounts,
		"The service accounts that may report for each node, as <namespace>:<name>, for example a monitor of the "+
			"switches of a rack. Such an account must send the token of a scheduled pod, such as a projected token: "+
			"a token with no pod, or of a pod with no node, gets PermissionDenied. Each other caller may report only "+
			"for the node of its pod: its token must be the token of a pod on that node.")
	fs.IntVar(&s.TokenCacheSize, "grpc-token-cache-size", s.TokenCacheSize,
		"The number of the verdicts of the TokenReviews that the apiserver keeps, each for 2 minutes. Set it larger "+
			"than the number of the tokens of the callers.")
}

// addLimitFlags adds the flags of the rate limits of the incident gRPC API to fs.
func (s *ServerRunOptions) addLimitFlags(fs *pflag.FlagSet) {
	fs.Float64Var(&s.RequestLimits.RequestsPerMinute, "grpc-requests-per-node-per-minute",
		s.RequestLimits.RequestsPerMinute,
		"The primary limit: the requests of each node in a minute. A request of a node-local caller counts for the "+
			"node of its token. A request of a privileged caller counts for each node of its batch. Over the limit, "+
			"the reply is ResourceExhausted. Each replica has its own limits, so the limit of the cluster is up to the "+
			"number of the replicas times the limit.")
	fs.IntVar(&s.RequestLimits.Burst, "grpc-request-burst-per-node", s.RequestLimits.Burst,
		"The burst of the requests of each node.")
	fs.IntVar(&s.StateLimits.Changes, "grpc-state-changes-per-impact", s.StateLimits.Changes,
		"The secondary limit: the state changes of each impact of a node in --grpc-state-change-window, as a token "+
			"bucket with this burst. A report changes the state of an impact when it opens a resolved impact, or "+
			"resolves an open impact. Each report of an impact needs a token, and the apiserver gives the token "+
			"back when the report changes no state. Over the limit, the reply is ResourceExhausted.")
	fs.DurationVar(&s.StateLimits.Window, "grpc-state-change-window", s.StateLimits.Window,
		"The window of --grpc-state-changes-per-impact.")
}

// addKubeFlags adds the flags of the client of the kube-apiserver to fs.
func (s *ServerRunOptions) addKubeFlags(fs *pflag.FlagSet) {
	fs.StringVar(&s.Kubeconfig, "kubeconfig", s.Kubeconfig,
		"Path to the kubeconfig file of the cluster of the Nodes. In the CRD mode, the incident service also writes "+
			"the Incidents and the IncidentReports there. An empty value uses the in-cluster configuration.")
	fs.Float32Var(&s.KubeAPIQPS, "kube-api-qps", s.KubeAPIQPS,
		"The QPS limit of the requests of the incident service to the kube-apiserver.")
	fs.IntVar(&s.KubeAPIBurst, "kube-api-burst", s.KubeAPIBurst,
		"The burst limit of the requests of the incident service to the kube-apiserver.")
}

// addHistoryFlags adds the flags of the history to fs.
func (s *ServerRunOptions) addHistoryFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&s.HistoryEnabled, "history-enabled", s.HistoryEnabled,
		"Create an IncidentReport for each incident of a node whose Incident the incident service changed, after "+
			"all the writes of the Incidents of the batch: in the group of the mode. A batch that changes no Incident, "+
			"such as a heartbeat, creates no report. A failed report goes to the log, and does not change the reply.")
}
