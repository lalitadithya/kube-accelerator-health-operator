package app

import (
	"context"
	"fmt"

	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/newnode"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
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

	// ComponentConfig is the configuration of each controller.
	ComponentConfig config.ControllerManagerConfiguration

	// RESTConfig is the configuration of the client of the controller: its credentials and its rate limit.
	RESTConfig *rest.Config

	// Scheme is the scheme of the clients and of the manager.
	Scheme *runtime.Scheme

	// Reader reads the API server with the client of the controller.
	Reader client.Reader

	// Clientset is the typed client of the controller.
	Clientset kubernetes.Interface
}

// Controller is a controller of the controller-manager: its view of the shared cache, and the setup of its reconcilers.
type Controller struct {
	// View holds the transforms that give the controller only the fields that it reads of each object of the cache.
	View cache.Options

	// NodeKeys are the label and annotation keys of the Nodes that the rules of the controller read, or nil.
	NodeKeys *nodecache.Keys

	// PodLabelKeys are the label keys of the Pods that the rules of the controller read.
	PodLabelKeys []string

	// Setup registers the reconcilers of the controller with mgr, the manager as the controller sees it.
	Setup func(ctx context.Context, mgr ctrl.Manager, shared cache.Cache) error
}

// ControllerConstructor reads what a controller needs at its start, such as its policies, and returns the controller.
// Kubernetes: cmd/kube-controller-manager/app/controller_descriptor.go: ControllerConstructor
type ControllerConstructor func(ctx context.Context, cc ControllerContext) (*Controller, error)

// NewControllerDescriptors returns the constructor of each controller, by the name that --controllers takes.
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

// newQuarantineController returns the quarantine stage, with the PipelinePolicies that it reads once at its start.
func newQuarantineController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	keys := quarantinecontroller.NodeKeys(policies)

	return &Controller{
		View:     quarantinecontroller.CacheOptions(keys),
		NodeKeys: &keys,
		Setup: func(ctx context.Context, mgr ctrl.Manager, shared cache.Cache) error {
			breakers, err := quarantinecontroller.LoadCircuitBreakers(ctx, policies, shared, cc.Clientset,
				cc.Options.LeaderElection.ResourceNamespace)
			if err != nil {
				return err
			}

			return setup(mgr, quarantinecontroller.Name, quarantinecontroller.NewReconciler(mgr.GetClient(),
				mgr.GetCache(), cc.Clientset.CoreV1().Nodes(), policies, breakers))
		},
	}, nil
}

// newDrainerController returns the drain stage, with the PipelinePolicies that it reads once at its start.
func newDrainerController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	sections, err := evaluator.CompileSections(ctx, policies)
	if err != nil {
		return nil, err
	}

	kinds, err := devices.Load(cc.ComponentConfig.Drainer.DeviceConfig)
	if err != nil {
		return nil, err
	}

	keys := sections.NodeFields()

	return &Controller{
		View:         drainercontroller.CacheOptions(sections),
		NodeKeys:     &keys,
		PodLabelKeys: sections.PodLabelKeys(),
		Setup: func(ctx context.Context, mgr ctrl.Manager, _ cache.Cache) error {
			if err := informers.SetupIndexes(ctx, mgr.GetFieldIndexer()); err != nil {
				return fmt.Errorf("failed to add the index of the pods by node: %w", err)
			}

			if len(kinds) > 0 {
				if _, err := mgr.GetCache().GetInformer(ctx, &resourcev1.ResourceClaim{}); err != nil {
					return fmt.Errorf("failed to add the informer of the ResourceClaims: %w", err)
				}

				klog.FromContext(ctx).Info("Read the device kinds of the pod device mapper: a drain for the failures "+
					"of devices moves only their pods", "kinds", kinds.Names())
			}

			podInformers := informers.NewInformers(mgr.GetCache(), cc.Clientset, kinds)

			return setup(mgr, drainercontroller.Name, drainercontroller.NewReconciler(mgr.GetClient(), podInformers,
				evaluator.NewNodeDrainEvaluator(policies, sections, podInformers)))
		},
	}, nil
}

// newRemediationController returns the remediation stage, with the PipelinePolicies that it reads once at its start.
func newRemediationController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	return &Controller{
		View: remediationcontroller.CacheOptions(),
		Setup: func(_ context.Context, mgr ctrl.Manager, _ cache.Cache) error {
			requests := remediationrequests.NewClient(mgr.GetClient(), mgr.GetAPIReader(), cc.Scheme)

			return setup(mgr, remediationcontroller.Name, remediationcontroller.NewReconciler(mgr.GetClient(),
				policies, requests, mgr.GetAPIReader()))
		},
	}, nil
}

// newRevalidationController returns the revalidation stage, with the PipelinePolicies that it reads once at its start.
func newRevalidationController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, err := pipelinepolicy.Load(ctx, cc.Reader)
	if err != nil {
		return nil, err
	}

	return &Controller{
		View: revalidationcontroller.CacheOptions(),
		Setup: func(_ context.Context, mgr ctrl.Manager, _ cache.Cache) error {
			validations := revalidationrequests.NewClient(mgr.GetClient(), mgr.GetAPIReader(), cc.Scheme)

			return setup(mgr, revalidationcontroller.Name, revalidationcontroller.NewReconciler(mgr.GetClient(),
				policies, validations, mgr.GetAPIReader()))
		},
	}, nil
}

// newLifecycleController returns the lifecycle stage: its three reconcilers, and the cache of the test resources.
func newLifecycleController(_ context.Context, cc ControllerContext) (*Controller, error) {
	return &Controller{
		View: lifecycle.CacheOptions(),
		Setup: func(ctx context.Context, mgr ctrl.Manager, _ cache.Cache) error {
			namespace := cc.ComponentConfig.Lifecycle.TestNamespace

			testCacheOptions := lifecycle.TestCacheOptions(namespace)
			testCacheOptions.HTTPClient = mgr.GetHTTPClient()
			testCacheOptions.Scheme = cc.Scheme
			testCacheOptions.Mapper = mgr.GetRESTMapper()

			testCache, err := cache.New(mgr.GetConfig(), testCacheOptions)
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

// newTTLController returns the TTL controller of the Incidents.
func newTTLController(_ context.Context, cc ControllerContext) (*Controller, error) {
	return &Controller{
		View: ttl.CacheOptions(),
		Setup: func(_ context.Context, mgr ctrl.Manager, _ cache.Cache) error {
			return setup(mgr, ttl.Name, ttl.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(),
				cc.ComponentConfig.TTL.IncidentTTL, clock.RealClock{}))
		},
	}, nil
}

// newNodeConditionsController returns the node condition controller.
func newNodeConditionsController(context.Context, ControllerContext) (*Controller, error) {
	return &Controller{
		View: nodeconditions.CacheOptions(),
		Setup: func(_ context.Context, mgr ctrl.Manager, _ cache.Cache) error {
			return setup(mgr, nodeconditions.Name, nodeconditions.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(),
				clock.RealClock{}))
		},
	}, nil
}

// reconciler is a reconciler that registers itself with a manager, as each reconciler of the pipeline does.
type reconciler interface {
	// SetupWithManager registers the reconciler with mgr.
	SetupWithManager(mgr ctrl.Manager) error
}

// setup registers r with mgr, and names the controller in the error.
func setup(mgr ctrl.Manager, name string, r reconciler) error {
	if err := r.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("failed to set up the %s controller: %w", name, err)
	}

	return nil
}
