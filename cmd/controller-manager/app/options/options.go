package options

import (
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	cliflag "k8s.io/component-base/cli/flag"
	componentbaseconfig "k8s.io/component-base/config"
	componentbaseoptions "k8s.io/component-base/config/options"
	"k8s.io/component-base/featuregate"
	logsapi "k8s.io/component-base/logs/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// The names of the controllers, which --controllers takes.
const (
	// Quarantine is the name of the quarantine controller.
	Quarantine = "quarantine"
	// Drainer is the name of the drainer.
	Drainer = "drainer"
	// Remediation is the name of the remediation controller.
	Remediation = "remediation"
	// Revalidation is the name of the revalidation controller.
	Revalidation = "revalidation"
	// Lifecycle is the name of the lifecycle controller.
	Lifecycle = "lifecycle"
	// TTL is the name of the TTL controller.
	TTL = "ttl"
	// NodeConditions is the name of the node condition controller.
	NodeConditions = "nodeconditions"
)

// ControllerNames are the names of the controllers, in the order of the pipeline.
var ControllerNames = []string{Quarantine, Drainer, Remediation, Revalidation, Lifecycle, TTL, NodeConditions}

// LeaseName is the default name of the lease of the leader election.
const LeaseName = "controller-manager"

// Options holds the options of the controller-manager.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions
type Options struct {
	// Logs is the configuration of the logs.
	Logs *logsapi.LoggingConfiguration

	// FeatureGate holds the feature gates of the controller-manager. It has only the logging gates of component-base.
	FeatureGate featuregate.MutableVersionedFeatureGate

	// Controllers is the list of the controllers to run, in the format of --controllers.
	Controllers []string

	// Kubeconfig is the kubeconfig file of the cluster, or empty for the in-cluster configuration.
	Kubeconfig string
	// KubeAPIQPS is the QPS of the client of the manager.
	KubeAPIQPS float32
	// KubeAPIBurst is the burst of the client of the manager.
	KubeAPIBurst int
	// UseServiceAccountCredentials gives each controller a client with the token of its own ServiceAccount.
	UseServiceAccountCredentials bool
	// ServiceAccountNamespace is the namespace of the ServiceAccounts of the controllers.
	ServiceAccountNamespace string
	// IncidentsFromAPIServer reads and writes the Incidents in the group of the apiserver, in place of the CRD.
	IncidentsFromAPIServer bool

	// MetricsBindAddress is the address of the metrics endpoint. 0 disables it.
	MetricsBindAddress string

	// MetricsSecure serves the metrics endpoint over HTTPS, with authentication and authorization.
	MetricsSecure bool
	// HealthProbeBindAddress is the address of the /healthz and /readyz endpoints. 0 disables them.
	HealthProbeBindAddress string

	// TracingConfigFile is the file of the tracing configuration, or empty for no tracing.
	TracingConfigFile string

	// LeaderElection lets one replica at a time run the controllers.
	LeaderElection componentbaseconfig.LeaderElectionConfiguration

	// Quarantine holds the options of the quarantine controller.
	Quarantine *QuarantineControllerOptions
	// Drainer holds the options of the drainer.
	Drainer *DrainerControllerOptions
	// Remediation holds the options of the remediation controller.
	Remediation *RemediationControllerOptions
	// Revalidation holds the options of the revalidation controller.
	Revalidation *RevalidationControllerOptions
	// Lifecycle holds the options of the lifecycle controller.
	Lifecycle *LifecycleControllerOptions
	// TTL holds the options of the TTL controller.
	TTL *TTLControllerOptions
	// NodeConditions holds the options of the node condition controller.
	NodeConditions *NodeConditionsControllerOptions
}

// NewOptions returns the Options with the default values.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: NewKubeControllerManagerOptions
func NewOptions() *Options {
	featureGate := featuregate.NewFeatureGate()
	utilruntime.Must(logsapi.AddFeatureGates(featureGate))

	return &Options{
		Logs:                         logsapi.NewLoggingConfiguration(),
		FeatureGate:                  featureGate,
		Controllers:                  []string{"*"},
		KubeAPIQPS:                   20,
		KubeAPIBurst:                 40,
		UseServiceAccountCredentials: true,
		MetricsBindAddress:           ":8443",
		MetricsSecure:                true,
		HealthProbeBindAddress:       ":8081",
		LeaderElection: componentbaseconfig.LeaderElectionConfiguration{
			LeaderElect:   true,
			LeaseDuration: metav1.Duration{Duration: 15 * time.Second},
			RenewDeadline: metav1.Duration{Duration: 10 * time.Second},
			RetryPeriod:   metav1.Duration{Duration: 2 * time.Second},
			ResourceLock:  resourcelock.LeasesResourceLock,
		},
		Quarantine:     newQuarantineControllerOptions(),
		Drainer:        newDrainerControllerOptions(),
		Remediation:    newRemediationControllerOptions(),
		Revalidation:   newRevalidationControllerOptions(),
		Lifecycle:      newLifecycleControllerOptions(),
		TTL:            newTTLControllerOptions(),
		NodeConditions: newNodeConditionsControllerOptions(),
	}
}

// Flags returns the flags of the controller-manager in named flag sets, with one flag set for each controller.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions.Flags
func (o *Options) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	o.FeatureGate.AddFlag(fs)
	fs.StringSliceVar(&o.Controllers, "controllers", o.Controllers,
		"Set the controllers to run, from "+strings.Join(ControllerNames, ", ")+
			": * for all, and -<name> to remove one.")
	fs.StringVar(&o.Kubeconfig, "kubeconfig", o.Kubeconfig,
		"Set the path of the kubeconfig file; with no path, use the in-cluster configuration.")
	fs.Float32Var(&o.KubeAPIQPS, "kube-api-qps", o.KubeAPIQPS,
		"Set the QPS of the shared client of the informers, the leader election and the token requests.")
	fs.IntVar(&o.KubeAPIBurst, "kube-api-burst", o.KubeAPIBurst,
		"Set the burst of the shared client of the informers, the leader election and the token requests.")
	fs.BoolVar(&o.UseServiceAccountCredentials, "use-service-account-credentials", o.UseServiceAccountCredentials,
		"Give each controller a client with the token of its own ServiceAccount.")
	fs.StringVar(&o.ServiceAccountNamespace, "service-account-namespace", o.ServiceAccountNamespace,
		"Set the namespace of the controller ServiceAccounts; in a pod, the default is the namespace of the pod.")
	fs.BoolVar(&o.IncidentsFromAPIServer, "incidents-from-apiserver", o.IncidentsFromAPIServer,
		"Read and write the Incidents in the API group of the apiserver, not as custom resources.")

	fs = fss.FlagSet("serving")
	fs.StringVar(&o.MetricsBindAddress, "metrics-bind-address", o.MetricsBindAddress,
		"Set the address of the metrics endpoint, such as :8443; 0 turns it off.")
	fs.BoolVar(&o.MetricsSecure, "metrics-secure", o.MetricsSecure,
		"Serve the metrics endpoint over HTTPS, with authentication and authorization.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", o.HealthProbeBindAddress,
		"Set the address of the /healthz and /readyz endpoints, such as :8081; 0 turns them off.")

	componentbaseoptions.BindLeaderElectionFlags(&o.LeaderElection, fss.FlagSet("leader election"))
	logsapi.AddFlags(o.Logs, fss.FlagSet("logs"))
	fss.FlagSet("tracing").StringVar(&o.TracingConfigFile, "tracing-config-file", o.TracingConfigFile,
		"Set the file of the tracing configuration: a TracingConfiguration of apiserver.config.k8s.io/v1.")

	o.Quarantine.AddFlags(fss.FlagSet("quarantine controller"))
	o.Drainer.AddFlags(fss.FlagSet("drainer controller"))
	o.Remediation.AddFlags(fss.FlagSet("remediation controller"))
	o.Revalidation.AddFlags(fss.FlagSet("revalidation controller"))
	o.Lifecycle.AddFlags(fss.FlagSet("lifecycle controller"))
	o.TTL.AddFlags(fss.FlagSet("ttl controller"))
	o.NodeConditions.AddFlags(fss.FlagSet("nodeconditions controller"))

	return fss
}

// ApplyTo fills cfg with the options of each controller.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions.ApplyTo
func (o *Options) ApplyTo(cfg *config.ControllerManagerConfiguration) error {
	for _, err := range []error{
		o.Quarantine.ApplyTo(&cfg.Quarantine),
		o.Drainer.ApplyTo(&cfg.Drainer),
		o.Remediation.ApplyTo(&cfg.Remediation),
		o.Revalidation.ApplyTo(&cfg.Revalidation),
		o.Lifecycle.ApplyTo(&cfg.Lifecycle),
		o.TTL.ApplyTo(&cfg.TTL),
		o.NodeConditions.ApplyTo(&cfg.NodeConditions),
	} {
		if err != nil {
			return err
		}
	}

	return nil
}

// IsControllerEnabled reports whether --controllers turns on the controller name.
// Kubernetes: k8s.io/controller-manager/app/helper.go: IsControllerEnabled
func (o *Options) IsControllerEnabled(name string) bool {
	hasStar := false

	for _, controller := range o.Controllers {
		switch controller {
		case name:
			return true
		case "-" + name:
			return false
		case "*":
			hasStar = true
		}
	}

	return hasStar
}

// EnabledControllers returns the names of the controllers that --controllers turns on, in the order of the pipeline.
func (o *Options) EnabledControllers() []string {
	var enabled []string

	for _, name := range ControllerNames {
		if o.IsControllerEnabled(name) {
			enabled = append(enabled, name)
		}
	}

	return enabled
}
