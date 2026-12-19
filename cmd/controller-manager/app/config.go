package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// gracefulShutdownTimeout is the longest wait for the reconciles in flight at shutdown. The termination grace period
// of the pod must be longer.
const gracefulShutdownTimeout = 20 * time.Second

// Config is the configuration of the controller-manager: the controller that the process runs, and its manager.
type Config struct {
	Options options.CompletedOptions

	// Controller is the controller of the process, from its constructor.
	Controller *Controller

	// Manager runs the controller, the metrics and health endpoints, and the leader election.
	Manager ctrl.Manager
}

type completedConfig struct {
	Options options.CompletedOptions

	Controller *Controller

	Manager ctrl.Manager
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig comes from Complete.
	*completedConfig
}

// Complete fills in the fields that have no value.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{
		Options:    c.Options,
		Controller: c.Controller,
		Manager:    c.Manager,
	}}
}

// NewConfig creates the resources of the controller of the process, but runs none of them. The constructor of the
// controller reads what it needs at the start, such as its policies. Then NewConfig creates the manager, with its
// client, the cache that the controller asks for, its endpoints and its leader election.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	name := opts.Controller()

	constructor, ok := NewControllerDescriptors()[name]
	if !ok {
		return nil, fmt.Errorf("no controller %q", name)
	}

	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig = rest.AddUserAgent(restConfig, name)

	scheme := kubeclient.NewScheme(opts.IncidentsFromAPIServer)

	reader, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the API server: %w", err)
	}

	controller, err := constructor(ctx, ControllerContext{Options: opts, RESTConfig: restConfig, Scheme: scheme,
		Reader: reader})
	if err != nil {
		return nil, err
	}

	mgr, err := newManager(restConfig, scheme, opts, controller.Cache)
	if err != nil {
		return nil, err
	}

	return &Config{Options: opts, Controller: controller, Manager: mgr}, nil
}

// newManager creates the manager of the controller with the options of its cache, and its health and readiness
// checks. Its replicas elect a leader, and only the leader runs the controller. The builder of each reconciler of the
// controller takes the number of its concurrent passes from the options of the manager: --concurrent-reconciles.
func newManager(restConfig *rest.Config, scheme *runtime.Scheme, opts options.CompletedOptions,
	cacheOptions cache.Options) (ctrl.Manager, error) {
	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme:     scheme,
		Cache:      cacheOptions,
		Controller: config.Controller{MaxConcurrentReconciles: opts.ConcurrentReconciles},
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
		// The process ends when the manager stops. Thus the leader releases the lease at once, and another replica
		// does not wait for it to expire.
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

	return mgr, nil
}

// informersSynced is a readiness check. It passes when the informers of c, such as the informer of the Incidents, hold
// the objects of the API server.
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

// restConfig returns the configuration of the client of the API server: the kubeconfig file, or the in-cluster
// configuration when kubeconfig is empty. It never uses the default kubeconfig of the user.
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
