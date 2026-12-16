package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/remediation/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// gracefulShutdownTimeout is the longest wait for the reconciles in flight at
// shutdown. The termination grace period of the pod must be longer.
const gracefulShutdownTimeout = 20 * time.Second

// Config is the configuration of the remediation controller.
type Config struct {
	Options options.CompletedOptions

	// Manager runs the controllers, the metrics and health endpoints, and the
	// leader election.
	Manager ctrl.Manager

	// Store is where the controllers read the Incidents and write their
	// status.
	Store datastore.IncidentStore

	// Policies holds the RemediationPolicies, which decide the remediations.
	// The controller reads them once, at the start.
	Policies *evaluator.Policies

	// Requests creates the RemediationRequests and reads their state.
	Requests *requests.Client

	// Validations creates the ValidationRequests that revalidate the nodes
	// after their remediation, and reads their state.
	Validations *revalidation.Client
}

type completedConfig struct {
	Options options.CompletedOptions

	Manager ctrl.Manager

	Store datastore.IncidentStore

	Policies *evaluator.Policies

	Requests *requests.Client

	Validations *revalidation.Client
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig
	// comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value.
func (c *Config) Complete() (CompletedConfig, error) {
	return CompletedConfig{&completedConfig{
		Options: c.Options,

		Manager: c.Manager,

		Store: c.Store,

		Policies: c.Policies,

		Requests: c.Requests,

		Validations: c.Validations,
	}}, nil
}

// NewConfig creates the resources of the remediation controller, but runs none
// of them. They are the manager, with its client, its cache and its endpoints,
// and the store of the Incidents. They also include the policies, and the
// clients of the RemediationRequests and of the ValidationRequests. It reads
// the RemediationPolicies once. It fails when a rule does not compile, as
// fault-remediation of NVSentinel does with its configuration. The controller
// keeps no Node cache: it reads the Nodes from the API server, as
// fault-remediation does.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig = rest.AddUserAgent(restConfig, "remediation")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme: scheme,
		// Only the API server reads the managed fields, so the informers drop
		// them.
		Cache: cache.Options{DefaultTransform: cache.TransformStripManagedFields()},
		Metrics: metricsserver.Options{
			BindAddress: opts.MetricsBindAddress,
		},
		HealthProbeBindAddress:     opts.HealthProbeBindAddress,
		LeaderElection:             leaderElection.LeaderElect,
		LeaderElectionResourceLock: leaderElection.ResourceLock,
		LeaderElectionID:           leaderElection.ResourceName,
		LeaderElectionNamespace:    leaderElection.ResourceNamespace,
		LeaseDuration:              &leaderElection.LeaseDuration.Duration,
		RenewDeadline:              &leaderElection.RenewDeadline.Duration,
		RetryPeriod:                &leaderElection.RetryPeriod.Duration,
		// The process ends when the manager stops. Thus the leader releases
		// the lease at once, and another replica does not wait for it to
		// expire.
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       &shutdownTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create the manager: %w", err)
	}

	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return nil, fmt.Errorf("failed to add the health check: %w", err)
	}

	if err := mgr.AddReadyzCheck("informers", informersSynced(mgr.GetCache())); err != nil {
		return nil, fmt.Errorf("failed to add the readiness check: %w", err)
	}

	policies, err := evaluator.LoadPolicies(ctx, mgr.GetAPIReader())
	if err != nil {
		return nil, err
	}

	return &Config{
		Options:  opts,
		Manager:  mgr,
		Store:    datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient()),
		Policies: policies,
		Requests: requests.NewClient(mgr.GetClient(), mgr.GetAPIReader(), scheme),

		Validations: revalidation.NewClient(mgr.GetClient(), mgr.GetAPIReader(), scheme),
	}, nil
}

// informersSynced is a readiness check. It passes when the informers of c,
// such as the informer of the Incidents, hold the objects of the API server.
func informersSynced(c cache.Cache) healthz.Checker {
	return func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), time.Second)
		defer cancel()

		if !c.WaitForCacheSync(ctx) {
			return errors.New("the informers have not synced")
		}

		return nil
	}
}

// restConfig returns the configuration of the client of the API server: the
// kubeconfig file, or the in-cluster configuration when kubeconfig is empty. It
// never uses the default kubeconfig of the user.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration; set --kubeconfig outside a cluster: %w", err)
		}

		return config, nil
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return config, nil
}
