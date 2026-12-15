package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/drainer/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
)

// gracefulShutdownTimeout bounds the wait for the reconciles in flight at
// shutdown. The termination grace period of the pod leaves margin over it.
const gracefulShutdownTimeout = 20 * time.Second

// Config is the configuration of the drainer.
type Config struct {
	Options options.CompletedOptions

	// Manager runs the controllers, the metrics and health endpoints, and the
	// leader election.
	Manager ctrl.Manager

	// Store is where the controllers read the Incidents and write their
	// status.
	Store datastore.IncidentStore

	// Informers read the pods and the nodes, and evict and delete the pods.
	Informers *informers.Informers

	// Evaluator decides the drains, with the DrainPolicies read at the start.
	Evaluator *evaluator.NodeDrainEvaluator
}

type completedConfig struct {
	Options options.CompletedOptions

	Manager ctrl.Manager

	Store datastore.IncidentStore

	Informers *informers.Informers

	Evaluator *evaluator.NodeDrainEvaluator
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

		Informers: c.Informers,

		Evaluator: c.Evaluator,
	}}, nil
}

// NewConfig creates all the resources for running the drainer, but runs none
// of them: the manager, with its client, its cache and its endpoints, the
// store of the Incidents, and the informers and the evaluator of the drains.
// It reads the DrainPolicies, once, and fails when one of their rules does not
// compile, as the node-drainer of NVSentinel does with its configuration. The
// caches keep only the fields of the pods and of the nodes that the policies
// read, so the policies are read before the manager is created.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig = rest.AddUserAgent(restConfig, "drainer")

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	reader, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the API server: %w", err)
	}

	policies, err := evaluator.LoadPolicies(ctx, reader)
	if err != nil {
		return nil, err
	}

	nodeFields := policies.NodeFields()

	kinds, err := devices.Load(opts.DeviceConfig)
	if err != nil {
		return nil, err
	}

	leaderElection := opts.LeaderElection
	shutdownTimeout := gracefulShutdownTimeout

	mgr, err := ctrl.NewManager(restConfig, ctrl.Options{
		Scheme: scheme,
		// Only the API server reads the managed fields, so the informers drop
		// them. The pods and the nodes keep only what the drains read.
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}:               {Transform: informers.PodTransform(policies.PodLabelKeys()...)},
				&corev1.Node{}:              {Transform: informers.NodeTransform(nodeFields)},
				&resourcev1.ResourceClaim{}: {Transform: informers.ResourceClaimTransform},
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

	if err := informers.SetupIndexes(ctx, mgr.GetFieldIndexer()); err != nil {
		return nil, fmt.Errorf("failed to add the index of the pods by node: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	// A partial drain reads the claims of the pods. The informer starts with the cache, so that the readiness check
	// waits for it, and the first drain does not.
	if len(kinds) > 0 {
		if _, err := mgr.GetCache().GetInformer(ctx, &resourcev1.ResourceClaim{}); err != nil {
			return nil, fmt.Errorf("failed to add the informer of the ResourceClaims: %w", err)
		}

		klog.FromContext(ctx).Info("Read the device kinds of the pod device mapper: a drain for the failures of "+
			"devices moves only their pods", "kinds", kinds.Names())
	}

	podInformers := informers.NewInformers(mgr.GetCache(), clientset, mgr.GetEventRecorder("drainer"), nodeFields,
		kinds)

	return &Config{
		Options:   opts,
		Manager:   mgr,
		Store:     datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient()),
		Informers: podInformers,
		Evaluator: evaluator.NewNodeDrainEvaluator(policies, podInformers),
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
