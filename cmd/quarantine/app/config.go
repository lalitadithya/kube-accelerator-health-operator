package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/quarantine/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
)

// gracefulShutdownTimeout bounds the wait for the reconciles in flight at
// shutdown. The termination grace period of the pod leaves margin over it.
const gracefulShutdownTimeout = 20 * time.Second

// Config is the configuration of the quarantine controller.
type Config struct {
	Options options.CompletedOptions

	// Manager runs the controllers, the metrics and health endpoints, and the
	// leader election.
	Manager ctrl.Manager

	// Store is where the controllers read the Incidents and write their
	// status.
	Store datastore.IncidentStore

	// Clientset patches the Nodes.
	Clientset kubernetes.Interface

	// Policies is the rule sets of the QuarantinePolicies, read at the start.
	Policies *controller.Policies
}

type completedConfig struct {
	Options options.CompletedOptions

	Manager ctrl.Manager

	Store datastore.IncidentStore

	Clientset kubernetes.Interface

	Policies *controller.Policies
}

// CompletedConfig is a Config that Complete has filled in.
type CompletedConfig struct {
	// Embed a private pointer that cannot be instantiated outside of this package.
	*completedConfig
}

// Complete fills in the fields that are not set.
func (c *Config) Complete() (CompletedConfig, error) {
	return CompletedConfig{&completedConfig{
		Options: c.Options,

		Manager: c.Manager,

		Store: c.Store,

		Clientset: c.Clientset,

		Policies: c.Policies,
	}}, nil
}

// NewConfig creates all the resources for running the quarantine controller,
// but runs none of them: the manager, with its client, its cache and its
// endpoints, and the store of the Incidents. It reads the QuarantinePolicies,
// once, and fails when one of their rules does not compile, as the
// fault-quarantine of NVSentinel does with its configuration.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig = rest.AddUserAgent(restConfig, "quarantine")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme: scheme,
		// Only the API server reads the managed fields, so the informers drop
		// them, and the rules cannot read the status of a Node.
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: controller.TransformNode},
			},
		},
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
		// The process exits when the manager stops, so the leader gives up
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

	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	// The cache of the manager does not run yet, so the policies are read from the API server. The circuit breakers
	// count the nodes and the Incidents from the cache once it runs, and keep their state in ConfigMaps in the
	// namespace of the controller, as the circuit breaker of fault-quarantine does.
	policies, err := controller.LoadPolicies(ctx, mgr.GetAPIReader(), mgr.GetCache(), clientset,
		leaderElection.ResourceNamespace)
	if err != nil {
		return nil, err
	}

	return &Config{
		Options:   opts,
		Manager:   mgr,
		Store:     datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient()),
		Clientset: clientset,
		Policies:  policies,
	}, nil
}

// informersSynced is a readiness check that passes once the informers of c,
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
// in-cluster configuration, or the kubeconfig file when one is given. It never
// falls back to the default kubeconfig of the user.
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
