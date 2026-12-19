// Package options holds the flags and the options of the controller-manager: the options that all the controllers
// share, and the options of each controller in a flag set of its own.
package options

import (
	"slices"
	"strings"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// The names of the controllers, which --controller takes. Each is also the default name of the lease of the leader
// election of the controller.
const (
	Quarantine     = "quarantine"
	Drainer        = "drainer"
	Remediation    = "remediation"
	Revalidation   = "revalidation"
	Lifecycle      = "lifecycle"
	TTL            = "ttl"
	NodeConditions = "nodeconditions"
)

// ControllerNames are the names of the controllers, in order.
var ControllerNames = []string{Drainer, Lifecycle, NodeConditions, Quarantine, Remediation, Revalidation, TTL}

// Options holds the options of the controller-manager.
type Options struct {
	Logs *logsapi.LoggingConfiguration

	// FeatureGate holds the feature gates of the controller-manager. It has only the logging gates of component-base.
	FeatureGate featuregate.MutableVersionedFeatureGate

	// Controllers holds the values of --controller. Validate requires exactly one name of ControllerNames: each
	// process runs one controller.
	Controllers []string

	// Kubeconfig is the kubeconfig file of the cluster of the Incidents. An empty value uses the in-cluster
	// configuration.
	Kubeconfig string
	// KubeAPIQPS and KubeAPIBurst limit the requests of the controller to the API server.
	KubeAPIQPS   float32
	KubeAPIBurst int
	// IncidentsFromAPIServer reads and writes the Incidents in the group of the apiserver, in place of the CRD.
	IncidentsFromAPIServer bool
	// ConcurrentReconciles is the number of passes that each reconciler of the controller runs at the same time, each on
	// another object: the MaxConcurrentReconciles of controller-runtime.
	ConcurrentReconciles int

	// MetricsBindAddress is the address of the metrics endpoint. 0 disables it.
	MetricsBindAddress string

	// MetricsSecure serves the metrics endpoint over HTTPS, with the authentication and the authorization of the
	// kube-apiserver, as the scaffold of kubebuilder does. False serves plain HTTP with no check.
	MetricsSecure bool
	// HealthProbeBindAddress is the address of the /healthz and /readyz endpoints. 0 disables them.
	HealthProbeBindAddress string

	// TracingConfigFile is the file of the tracing configuration, in the format of the kube-apiserver. No file: no
	// tracing.
	TracingConfigFile string

	// LeaderElection lets one replica at a time run the controller. The lease has the name of the controller, unless
	// a flag sets it.
	LeaderElection componentbaseconfig.LeaderElectionConfiguration

	// Drainer, Lifecycle and TTL hold the options of the controllers that have flags of their own.
	Drainer   DrainerOptions
	Lifecycle LifecycleOptions
	TTL       TTLOptions

	// controllerFlags holds the flag set of each controller with flags of its own. Validate refuses a flag of a
	// controller that does not run.
	controllerFlags map[string]*pflag.FlagSet
}

// DrainerOptions are the options of the drainer.
type DrainerOptions struct {
	// DeviceConfig is the file of the device kinds of the pod device mapper, as JSON. A partial drain reads it to find
	// the pods of a failed device. An empty value drains the full node for each failure.
	DeviceConfig string
}

// LifecycleOptions are the options of the lifecycle controller.
type LifecycleOptions struct {
	// TestNamespace is the namespace where the validation controller creates the resources of the tests. An empty
	// value uses the namespace of the pod.
	TestNamespace string
}

// TTLOptions are the options of the TTL controller.
type TTLOptions struct {
	// IncidentTTL is the age at which the TTL controller deletes an Incident, whatever its status says.
	IncidentTTL time.Duration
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
		ConcurrentReconciles:   1,
		MetricsBindAddress:     ":8443",
		MetricsSecure:          true,
		HealthProbeBindAddress: ":8081",
		// The leader election has the defaults of the core components. Complete names the lease after the
		// controller.
		LeaderElection: componentbaseconfig.LeaderElectionConfiguration{
			LeaderElect:   true,
			LeaseDuration: metav1.Duration{Duration: 15 * time.Second},
			RenewDeadline: metav1.Duration{Duration: 10 * time.Second},
			RetryPeriod:   metav1.Duration{Duration: 2 * time.Second},
			ResourceLock:  resourcelock.LeasesResourceLock,
		},
		TTL: TTLOptions{
			// 14 days, as the default TTL of the maintenance requests of the janitor of NVSentinel.
			// NVSentinel: janitor/main.go: parseFlags
			IncidentTTL: 14 * 24 * time.Hour,
		},
	}
}

// Flags returns the flags of the controller-manager, in named sections. The flags of each controller are in a section
// of its own, as kube-controller-manager groups the flags of its controllers.
func (o *Options) Flags() (fss cliflag.NamedFlagSets) {
	fs := fss.FlagSet("generic")
	o.FeatureGate.AddFlag(fs)
	fs.StringSliceVar(&o.Controllers, "controller", o.Controllers,
		"The controller that the process runs: one of "+strings.Join(ControllerNames, ", ")+". Each process runs "+
			"exactly one controller.")
	fs.StringVar(&o.Kubeconfig, "kubeconfig", o.Kubeconfig,
		"Path to the kubeconfig file of the cluster of the Incidents. An empty value uses the in-cluster "+
			"configuration.")
	fs.Float32Var(&o.KubeAPIQPS, "kube-api-qps", o.KubeAPIQPS, "The QPS limit of the requests to the API server.")
	fs.IntVar(&o.KubeAPIBurst, "kube-api-burst", o.KubeAPIBurst, "The burst limit of the requests to the API server.")
	fs.BoolVar(&o.IncidentsFromAPIServer, "incidents-from-apiserver", o.IncidentsFromAPIServer,
		"Read, write and watch the Incidents in the API group of the apiserver, in place of the CRD. The "+
			"apiserver must serve them: its MongoDB mode, with --mongodb-uri-file. The client still connects to the "+
			"API server.")
	fs.IntVar(&o.ConcurrentReconciles, "concurrent-reconciles", o.ConcurrentReconciles,
		"The number of passes that each reconciler of the controller runs at the same time, each on another object. "+
			"It must be at least 1. The quarantine and lifecycle controllers accept only 1: the circuit breaker of the "+
			"quarantine checks, cordons and records in separate calls, and the gang reconciler of the lifecycle "+
			"controller works on single pods, so the passes of the pods of one gang can run at the same time.")

	fs = fss.FlagSet("serving")
	fs.StringVar(&o.MetricsBindAddress, "metrics-bind-address", o.MetricsBindAddress,
		"The address that the metrics endpoint binds to, such as :8443. 0 disables it.")
	fs.BoolVar(&o.MetricsSecure, "metrics-secure", o.MetricsSecure,
		"Serve the metrics endpoint over HTTPS with a self-signed certificate. A request needs a token that a "+
			"TokenReview authenticates, and the right to get the non-resource URL /metrics, which a "+
			"SubjectAccessReview checks. With false, the endpoint is plain HTTP with no check.")
	fs.StringVar(&o.HealthProbeBindAddress, "health-probe-bind-address", o.HealthProbeBindAddress,
		"The address that the /healthz and /readyz endpoints bind to, such as :8081. 0 disables them.")

	componentbaseoptions.BindLeaderElectionFlags(&o.LeaderElection, fss.FlagSet("leader election"))
	logsapi.AddFlags(o.Logs, fss.FlagSet("logs"))
	fss.FlagSet("tracing").StringVar(&o.TracingConfigFile, "tracing-config-file", o.TracingConfigFile,
		"The file of the tracing configuration: a TracingConfiguration of apiserver.config.k8s.io/v1, as for the "+
			"kube-apiserver. The controller sends its spans to the endpoint with OTLP over gRPC, with no TLS. It "+
			"starts no trace: a pass continues the trace of the annotation "+tracing.Annotation+" of its object, and "+
			"the objects that a pass creates carry the trace of the pass. Thus the controller reads only the "+
			"endpoint. With no file, the controller has no tracing.")

	o.controllerFlags = map[string]*pflag.FlagSet{
		Drainer:   fss.FlagSet("drainer controller"),
		Lifecycle: fss.FlagSet("lifecycle controller"),
		TTL:       fss.FlagSet("ttl controller"),
	}

	o.controllerFlags[Drainer].StringVar(&o.Drainer.DeviceConfig, "device-config", o.Drainer.DeviceConfig,
		"Path to the device kinds of the pod device mapper, as JSON. A drain for the failures of devices moves "+
			"only the pods of the failed devices, which the mapper records. An empty value drains the full node for "+
			"each failure.")
	o.controllerFlags[Lifecycle].StringVar(&o.Lifecycle.TestNamespace, "test-namespace", o.Lifecycle.TestNamespace,
		"The namespace where the validation controller creates the resources of the validation tests: the Jobs, "+
			"the Pods and the custom resources of the test runners. An empty value uses the namespace of the pod.")
	o.controllerFlags[TTL].DurationVar(&o.TTL.IncidentTTL, "incident-ttl", o.TTL.IncidentTTL,
		"The age at which the TTL controller deletes an Incident, whatever its status says. "+
			"It must be at least one minute.")

	return fss
}

// Controller returns the controller of the process: the value of --controller when it is exactly one name, else "".
func (o *Options) Controller() string {
	if len(o.Controllers) != 1 || !slices.Contains(ControllerNames, o.Controllers[0]) {
		return ""
	}

	return o.Controllers[0]
}
