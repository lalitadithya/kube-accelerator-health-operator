package app

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/newnode"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeconditions"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	remediationrequests "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	revalidationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/controller"
	revalidationrequests "github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ttl"
)

// ControllerContext is what the constructor of a controller gets.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: ControllerContext
type ControllerContext struct {
	// Options are the options of the process.
	Options options.CompletedOptions

	// RESTConfig is the configuration of the clients of the API server.
	RESTConfig *rest.Config

	// Scheme is the scheme of the clients and of the manager.
	Scheme *runtime.Scheme

	// Reader reads the API server directly. A constructor reads its policies with it, before the manager exists.
	Reader client.Reader
}

// Controller is a controller of the controller-manager: the options of the cache of its manager, and the setup of its
// reconcilers.
type Controller struct {
	// Cache holds the options of the cache of the manager: the transforms of the objects that the controller reads.
	Cache cache.Options

	// Setup registers the reconcilers of the controller with the manager, and the other parts that run with them.
	Setup func(ctx context.Context, mgr ctrl.Manager) error
}

// ControllerConstructor reads what a controller needs at its start, such as its policies, and returns the controller.
// A constructor fails when a policy or a test is not correct. Thus the controller does not start with a rule that it
// cannot read.
// Kubernetes: cmd/kube-controller-manager/app/controller_descriptor.go: ControllerConstructor
type ControllerConstructor func(ctx context.Context, cc ControllerContext) (*Controller, error)

// NewControllerDescriptors returns the table of the controllers: the name that --controller takes, and the
// constructor of the controller.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: NewControllerDescriptors
func NewControllerDescriptors() map[string]ControllerConstructor {
	return map[string]ControllerConstructor{
		options.Quarantine:     newQuarantineController,
		options.Drainer:        newDrainerController,
		options.Remediation:    newRemediationController,
		options.Revalidation:   newRevalidationController,
		options.Lifecycle:      newLifecycleController,
		options.TTL:            newTTLController,
		options.NodeConditions: newNodeConditionsController,
	}
}

// stripManagedFields is the cache of a controller with no other transform: only the API server reads the managed
// fields, so the informers drop them.
var stripManagedFields = cache.Options{DefaultTransform: cache.TransformStripManagedFields()}

// newQuarantineController returns the quarantine stage. It reads the PipelinePolicies once, at the start, as
// fault-quarantine of NVSentinel reads its configuration. The circuit breakers count the nodes and the Incidents in
// the cache after it starts. They keep their state in ConfigMaps in the namespace of the controller, as the circuit
// breaker of fault-quarantine does.
func newQuarantineController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	clientset, err := kubernetes.NewForConfig(cc.RESTConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	return &Controller{
		// [quarantinecontroller.TransformNode] also drops the status of a Node, which the rules cannot read.
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: quarantinecontroller.TransformNode},
			},
		},
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			breakers, err := quarantinecontroller.LoadCircuitBreakers(ctx, policies, mgr.GetCache(), clientset,
				cc.Options.LeaderElection.ResourceNamespace)
			if err != nil {
				return err
			}

			store := datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient())

			return setup(mgr, quarantinecontroller.Name, quarantinecontroller.NewReconciler(store, mgr.GetCache(),
				clientset.CoreV1().Nodes(), policies, breakers))
		},
	}, nil
}

// newDrainerController returns the drain stage. It reads the PipelinePolicies once, at the start, and fails when a
// rule does not compile. The cache keeps only the fields of the pods and the nodes that the drains read.
func newDrainerController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	sections, err := evaluator.CompileSections(ctx, policies)
	if err != nil {
		return nil, err
	}

	kinds, err := devices.Load(cc.Options.Drainer.DeviceConfig)
	if err != nil {
		return nil, err
	}

	clientset, err := kubernetes.NewForConfig(cc.RESTConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the clientset: %w", err)
	}

	return &Controller{
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}:               {Transform: informers.PodTransform(sections.PodLabelKeys()...)},
				&corev1.Node{}:              {Transform: informers.NodeTransform(sections.NodeFields())},
				&resourcev1.ResourceClaim{}: {Transform: informers.ResourceClaimTransform},
			},
		},
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			if err := informers.SetupIndexes(ctx, mgr.GetFieldIndexer()); err != nil {
				return fmt.Errorf("failed to add the index of the pods by node: %w", err)
			}

			// A partial drain reads the claims of the pods. The informer starts with the cache, so that the
			// readiness check waits for it, and the first drain does not.
			if len(kinds) > 0 {
				if _, err := mgr.GetCache().GetInformer(ctx, &resourcev1.ResourceClaim{}); err != nil {
					return fmt.Errorf("failed to add the informer of the ResourceClaims: %w", err)
				}

				klog.FromContext(ctx).Info("Read the device kinds of the pod device mapper: a drain for the failures "+
					"of devices moves only their pods", "kinds", kinds.Names())
			}

			podInformers := informers.NewInformers(mgr.GetCache(), clientset, kinds)
			store := datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient())

			return setup(mgr, drainercontroller.Name, drainercontroller.NewReconciler(store, podInformers,
				evaluator.NewNodeDrainEvaluator(policies, sections, podInformers)))
		},
	}, nil
}

// newRemediationController returns the remediation stage. It reads the PipelinePolicies once, at the start.
func newRemediationController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	return &Controller{
		Cache: stripManagedFields,
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			store := datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient())
			requests := remediationrequests.NewClient(mgr.GetClient(), mgr.GetAPIReader(), cc.Scheme)

			return setup(mgr, remediationcontroller.Name, remediationcontroller.NewReconciler(store, policies,
				requests, mgr.GetAPIReader()))
		},
	}, nil
}

// newRevalidationController returns the revalidation stage. It reads the PipelinePolicies once, at the start.
func newRevalidationController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	return &Controller{
		Cache: stripManagedFields,
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			store := datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient())
			validations := revalidationrequests.NewClient(mgr.GetClient(), mgr.GetAPIReader(), cc.Scheme)

			return setup(mgr, revalidationcontroller.Name, revalidationcontroller.NewReconciler(store, policies,
				validations, mgr.GetAPIReader()))
		},
	}, nil
}

// newLifecycleController returns the lifecycle stage: its three reconcilers run together. It reads the
// ValidationTests once, at the start, and fails when a test is not correct. The pods keep only what the gang
// reconciler reads.
func newLifecycleController(_ context.Context, cc ControllerContext) (*Controller, error) {
	return &Controller{
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}: {Transform: gang.TransformPod()},
			},
		},
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			namespace := cc.Options.Lifecycle.TestNamespace

			// The validation reconciler creates the resources of the tests in one namespace, so their informers
			// watch only that namespace. They have a cache of their own. The cache of the manager watches the pods of
			// all namespaces, but with only the fields that the gang reconciler reads.
			testCache, err := cache.New(cc.RESTConfig, cache.Options{
				HTTPClient:        mgr.GetHTTPClient(),
				Scheme:            cc.Scheme,
				Mapper:            mgr.GetRESTMapper(),
				DefaultNamespaces: map[string]cache.Config{namespace: {}},
				DefaultTransform:  cache.TransformStripManagedFields(),
			})
			if err != nil {
				return fmt.Errorf("failed to create the cache of the test resources: %w", err)
			}

			if err := mgr.Add(testCache); err != nil {
				return fmt.Errorf("failed to add the cache of the test resources: %w", err)
			}

			tests, err := validation.LoadTests(ctx, mgr.GetAPIReader(), mgr.GetRESTMapper())
			if err != nil {
				return err
			}

			if err := validation.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), testCache, mgr.GetScheme(), tests,
				namespace).SetupWithManager(ctx, mgr); err != nil {
				return fmt.Errorf("failed to set up the %s controller: %w", validation.Name, err)
			}

			if err := setup(mgr, newnode.Name, newnode.NewReconciler(mgr.GetClient())); err != nil {
				return err
			}

			return setup(mgr, gang.Name, gang.NewReconciler(mgr.GetClient()))
		},
	}, nil
}

// newTTLController returns the TTL controller of the Incidents. The cache holds the Incidents and the metadata of the
// Nodes. A read from the API server confirms each delete of an Incident.
func newTTLController(_ context.Context, cc ControllerContext) (*Controller, error) {
	return &Controller{
		Cache: stripManagedFields,
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			return setup(mgr, ttl.Name, ttl.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(),
				cc.Options.TTL.IncidentTTL, clock.RealClock{}))
		},
	}, nil
}

// newNodeConditionsController returns the node condition controller. The Nodes in the cache keep only what the
// controller reads (see [nodeconditions.TransformNode]). A read from the API server confirms each removal of the
// finalizer of the controller.
func newNodeConditionsController(context.Context, ControllerContext) (*Controller, error) {
	return &Controller{
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: nodeconditions.TransformNode},
			},
		},
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			return setup(mgr, nodeconditions.Name, nodeconditions.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(),
				clock.RealClock{}))
		},
	}, nil
}

// reconciler is a reconciler that registers itself with a manager, as each reconciler of the pipeline does.
type reconciler interface {
	SetupWithManager(mgr ctrl.Manager) error
}

// setup registers r with mgr, and names the controller in the error.
func setup(mgr ctrl.Manager, name string, r reconciler) error {
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", name, err)
	}

	return nil
}
