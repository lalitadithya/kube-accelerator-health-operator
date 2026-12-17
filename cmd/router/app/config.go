package app

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/router/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/history"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/nodeconditions"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server"
)

// gracefulShutdownTimeout is the longest wait for the reconciles of the
// controllers in flight at shutdown. The termination grace period of the pod
// must be longer.
const gracefulShutdownTimeout = 20 * time.Second

// Config is the configuration of the router.
type Config struct {
	Options options.CompletedOptions

	Server *server.Config

	// Client writes the Incidents. It reads the API server, with no cache.
	Client client.Client

	// Manager runs the controllers and the leader election. Only the replica
	// that leads runs the controllers.
	Manager ctrl.Manager

	// History sends the incidents to the library, with a client of its own.
	// It is nil when the history is off.
	History *history.Sender
}

type completedConfig struct {
	Options options.CompletedOptions

	Server server.CompletedConfig

	Client client.Client

	Manager ctrl.Manager

	History *history.Sender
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

		Server: c.Server.Complete(),

		Client: c.Client,

		Manager: c.Manager,

		History: c.History,
	}}, nil
}

// NewConfig creates the resources of the router, but runs none of them. It
// binds the listener, loads the TLS certificate, and creates the client of the
// API server. It also creates the manager of the controllers, with its cache
// and its leader election. The manager runs with the gRPC server: an
// error of either stops the router. The manager serves no metrics and no
// health endpoints. The probes of the router check the gRPC port. With the
// history on, it creates the sender of the history, which stops after the
// gRPC server.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	c := &Config{
		Options: opts,
		Server:  server.NewConfig(),
	}

	if err := opts.SecureServing.ApplyTo(ctx, &c.Server.SecureServing); err != nil {
		return nil, err
	}

	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig = rest.AddUserAgent(restConfig, "router")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	c.Client, err = client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the API server: %w", err)
	}

	c.Manager, err = newManager(restConfig, scheme, opts)
	if err != nil {
		return nil, err
	}

	c.Server.Background = append(c.Server.Background, c.Manager.Start)

	if opts.HistoryEnabled {
		// The user agent tells the requests of the history in the audit log.
		historyConfig := rest.AddUserAgent(rest.CopyConfig(restConfig), "router-history")

		if c.History, err = history.NewSender(historyConfig, opts.History); err != nil {
			return nil, err
		}

		c.Server.Sinks = append(c.Server.Sinks, c.History.Run)
	}

	return c, nil
}

// newManager returns the manager of the controllers. Its replicas elect a
// leader, and only the leader runs the controllers.
func newManager(restConfig *rest.Config, scheme *runtime.Scheme, opts options.CompletedOptions) (ctrl.Manager,
	error) {
	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme: scheme,
		// Only the API server reads the managed fields, so the informers drop
		// them. The Nodes keep only what the node condition controller reads
		// (see [nodeconditions.TransformNode]).
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: nodeconditions.TransformNode},
			},
		},
		Metrics:                    metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:     "0",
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

	return mgr, nil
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
