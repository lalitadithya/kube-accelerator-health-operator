package options

import (
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	cliflag "k8s.io/component-base/cli/flag"
	componentbaseconfig "k8s.io/component-base/config"
	componentbaseoptions "k8s.io/component-base/config/options"
	"k8s.io/component-base/featuregate"
	logsapi "k8s.io/component-base/logs/api/v1"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// ControllerNames are the names of the controllers, in the order of the pipeline.
var ControllerNames = []string{
	sharedtypes.QuarantineController,
	sharedtypes.DrainerController,
	sharedtypes.LogCollectorController,
	sharedtypes.RemediationController,
	sharedtypes.ValidationController,
	sharedtypes.NewNodeController,
	sharedtypes.NewNodeGateController,
	sharedtypes.PreflightController,
	sharedtypes.IncidentController,
	sharedtypes.IncidentReportController,
}

// disabledByDefault are the controllers that * does not turn on.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: ControllersDisabledByDefault
var disabledByDefault = []string{sharedtypes.IncidentReportController}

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
	// APIServerURL is the URL of the apiserver, which gets the requests of its API group straight from the controllers.
	APIServerURL string
	// APIServerCAFile is the file of the CA bundle of the certificate of the apiserver.
	APIServerCAFile string
	// ValidationTestDirs are the folders of the files of the ValidationTests, with one ValidationTest in each file.
	ValidationTestDirs []string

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
	// LogCollector holds the options of the logcollector controller.
	LogCollector *LogCollectorControllerOptions
	// Remediation holds the options of the remediation controller.
	Remediation *RemediationControllerOptions
	// Validation holds the options of the validation controller.
	Validation *ValidationControllerOptions
	// NewNode holds the options of the newnode controller.
	NewNode *NewNodeControllerOptions
	// NewNodeGate holds the options of the newnodegate controller.
	NewNodeGate *NewNodeGateControllerOptions
	// Preflight holds the options of the preflight controller.
	Preflight *PreflightControllerOptions
	// Incident holds the options of the incident controller.
	Incident *IncidentControllerOptions
	// IncidentReport holds the options of the incidentreport controller.
	IncidentReport *IncidentReportControllerOptions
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
			LeaseDuration: metav1.Duration{Duration: defaultLeaseDuration},
			RenewDeadline: metav1.Duration{Duration: defaultRenewDeadline},
			RetryPeriod:   metav1.Duration{Duration: defaultRetryPeriod},
			ResourceLock:  resourcelock.LeasesResourceLock,
		},
		Quarantine:     newQuarantineControllerOptions(),
		Drainer:        newDrainerControllerOptions(),
		LogCollector:   newLogCollectorControllerOptions(),
		Remediation:    newRemediationControllerOptions(),
		Validation:     newValidationControllerOptions(),
		NewNode:        newNewNodeControllerOptions(),
		NewNodeGate:    newNewNodeGateControllerOptions(),
		Preflight:      newPreflightControllerOptions(),
		Incident:       newIncidentControllerOptions(),
		IncidentReport: newIncidentReportControllerOptions(),
	}
}

// Flags returns the flags of the controller-manager in named flag sets, with one flag set for each controller.
// Kubernetes: cmd/kube-controller-manager/app/options/options.go: KubeControllerManagerOptions.Flags
func (o *Options) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	o.FeatureGate.AddFlag(fs)
	fs.StringSliceVar(
		&o.Controllers,
		"controllers",
		o.Controllers,
		"Set the controllers to run, from "+strings.Join(ControllerNames, ", ")+
			": * for all, and -<name> to remove one.",
	)
	fs.StringVar(
		&o.Kubeconfig,
		"kubeconfig",
		o.Kubeconfig,
		"Set the path of the kubeconfig file; with no path, use the in-cluster configuration.",
	)
	fs.Float32Var(
		&o.KubeAPIQPS,
		"kube-api-qps",
		o.KubeAPIQPS,
		"Set the QPS of the shared client of the informers, the leader election and the token requests.",
	)
	fs.IntVar(
		&o.KubeAPIBurst,
		"kube-api-burst",
		o.KubeAPIBurst,
		"Set the burst of the shared client of the informers, the leader election and the token requests.",
	)
	fs.BoolVar(
		&o.UseServiceAccountCredentials,
		"use-service-account-credentials",
		o.UseServiceAccountCredentials,
		"Give each controller a client with the token of its own ServiceAccount.",
	)
	fs.StringVar(
		&o.ServiceAccountNamespace,
		"service-account-namespace",
		o.ServiceAccountNamespace,
		"Set the namespace of the controller ServiceAccounts; in a pod, the default is the namespace of the pod.",
	)
	fs.StringVar(
		&o.APIServerURL,
		"apiserver-url",
		o.APIServerURL,
		"Set the URL of the apiserver, such as https://apiserver.<namespace>.svc, to read and write the Incidents in "+
			"its API group: the requests of the group go straight to it.",
	)
	fs.StringVar(
		&o.APIServerCAFile,
		"apiserver-ca-file",
		o.APIServerCAFile,
		"Set the file of the CA bundle of the certificate of the apiserver.",
	)
	fs.StringSliceVar(
		&o.ValidationTestDirs,
		"validation-test-dirs",
		o.ValidationTestDirs,
		"Set the folders of the ValidationTests, with the YAML of one ValidationTest in each file.",
	)

	fs = fss.FlagSet("serving")
	fs.StringVar(
		&o.MetricsBindAddress,
		"metrics-bind-address",
		o.MetricsBindAddress,
		"Set the address of the metrics endpoint, such as :8443; 0 turns it off.",
	)
	fs.BoolVar(
		&o.MetricsSecure,
		"metrics-secure",
		o.MetricsSecure,
		"Serve the metrics endpoint over HTTPS, with authentication and authorization.",
	)
	fs.StringVar(
		&o.HealthProbeBindAddress,
		"health-probe-bind-address",
		o.HealthProbeBindAddress,
		"Set the address of the /healthz and /readyz endpoints, such as :8081; 0 turns them off.",
	)

	componentbaseoptions.BindLeaderElectionFlags(&o.LeaderElection, fss.FlagSet("leader election"))
	logsapi.AddFlags(o.Logs, fss.FlagSet("logs"))

	fs = fss.FlagSet("tracing")
	fs.StringVar(
		&o.TracingConfigFile,
		"tracing-config-file",
		o.TracingConfigFile,
		"Set the file of the tracing configuration: a TracingConfiguration of apiserver.config.k8s.io/v1.",
	)

	o.Quarantine.AddFlags(fss.FlagSet("quarantine controller"))
	o.Drainer.AddFlags(fss.FlagSet("drainer controller"))
	o.LogCollector.AddFlags(fss.FlagSet("logcollector controller"))
	o.Remediation.AddFlags(fss.FlagSet("remediation controller"))
	o.Validation.AddFlags(fss.FlagSet("validation controller"))
	o.NewNode.AddFlags(fss.FlagSet("newnode controller"))
	o.NewNodeGate.AddFlags(fss.FlagSet("newnodegate controller"))
	o.Preflight.AddFlags(fss.FlagSet("preflight controller"))
	o.Incident.AddFlags(fss.FlagSet("incident controller"))
	o.IncidentReport.AddFlags(fss.FlagSet("incidentreport controller"))

	return fss
}

// IncidentsFromAPIServer reports whether the controllers read and write the Incidents in the apiserver of the URL.
func (o *Options) IncidentsFromAPIServer() bool {
	return o.APIServerURL != ""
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
			hasStar = !slices.Contains(disabledByDefault, name)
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
