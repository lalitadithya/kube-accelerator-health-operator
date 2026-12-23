package app

import (
	"context"
	"fmt"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/newnode"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	logcollectorcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
)

// ControllerContext is what the constructor of a controller gets.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: ControllerContext
type ControllerContext struct {
	// Options are the options of the process, with the configuration of each controller.
	Options options.CompletedOptions

	// Scheme is the scheme of the clients and of the manager.
	Scheme *runtime.Scheme

	// Clientset is the typed client of the controller.
	Clientset kubernetes.Interface

	// Policies are the PipelinePolicies that the manager read once, when the process started.
	Policies *pipelinepolicy.Policies

	// LifecyclePolicies are the LifecyclePolicies that the manager read once, when the process started.
	LifecyclePolicies *lifecyclepolicy.Policies

	// DeviceKinds are the device kinds of the node-agent, which the manager read when the process started.
	DeviceKinds v1alpha1.DeviceKinds

	// Tests are the ValidationTests by name, which the manager read from their files when the process started.
	Tests map[string]*v1alpha1.ValidationTest

	// ReadinessCriteria are the readiness criteria of the new nodes, which the manager read from their file at the start.
	ReadinessCriteria *readiness.Criteria
}

// Controller is a controller of the controller-manager: the setup of its reconcilers.
type Controller struct {
	// Setup registers the reconcilers of the controller with mgr, the manager as the controller sees it.
	Setup func(ctx context.Context, mgr ctrl.Manager) error
}

// ControllerConstructor reads what a controller needs at its start, such as its policies, and returns the controller.
// Kubernetes: cmd/kube-controller-manager/app/controller_descriptor.go: ControllerConstructor
type ControllerConstructor func(ctx context.Context, cc ControllerContext) (*Controller, error)

// NewControllerDescriptors returns the constructor of each controller, by the name that --controllers takes.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: NewControllerDescriptors
func NewControllerDescriptors() map[string]ControllerConstructor {
	return map[string]ControllerConstructor{
		options.Quarantine:   newQuarantineController,
		options.Drainer:      newDrainerController,
		options.LogCollector: newLogCollectorController,
		options.Remediation:  newRemediationController,
		options.Lifecycle:    newLifecycleController,
		options.Preflight:    newPreflightController,
		options.Incident:     newIncidentController,
	}
}

// newQuarantineController returns the quarantine stage, with the PipelinePolicies that the manager read at the start.
func newQuarantineController(_ context.Context, cc ControllerContext) (*Controller, error) {
	policies := cc.Policies

	return &Controller{
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			breakers, err := quarantinecontroller.LoadCircuitBreakers(ctx, policies, mgr.GetCache(), cc.Clientset,
				cc.Options.LeaderElection.ResourceNamespace)
			if err != nil {
				return fmt.Errorf("failed to load the circuit breakers: %w", err)
			}

			if err := quarantinecontroller.NewReconciler(mgr.GetClient(), cc.Clientset.CoreV1().Nodes(), policies,
				breakers).SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newDrainerController returns the drain stage, with the PipelinePolicies and the device kinds of the manager.
func newDrainerController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	policies, kinds := cc.Policies, cc.DeviceKinds

	if err := evaluator.CompileSections(ctx, policies); err != nil {
		return nil, fmt.Errorf("failed to compile the drain sections: %w", err)
	}

	return &Controller{
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			if len(kinds) > 0 {
				klog.FromContext(ctx).Info("Read the device kinds of the node-agent: a drain for the failures "+
					"of devices moves only their pods", "kinds", len(kinds))
			}

			drain := evaluator.NewNodeDrainEvaluator(policies, mgr.GetClient(), cc.Clientset, kinds)

			if err := drainercontroller.NewReconciler(mgr.GetClient(), cc.Clientset, kinds, drain, policies,
				cc.Options.Drainer.Namespace).SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newLogCollectorController returns the log collection stage, with the policies and the pod file that it reads now.
func newLogCollectorController(_ context.Context, cc ControllerContext) (*Controller, error) {
	pod, err := logcollectorcontroller.LoadPod(cc.Options.LogCollector.PodFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load the log collector pod: %w", err)
	}

	policies, namespace := cc.Policies, cc.Options.LogCollector.Namespace

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			if err := logcollectorcontroller.NewReconciler(mgr.GetClient(), policies, pod, namespace,
				clock.RealClock{}).SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newRemediationController returns the remediation stage, which also validates, with the policies of the manager.
func newRemediationController(_ context.Context, cc ControllerContext) (*Controller, error) {
	policies := cc.Policies

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			if err := remediationcontroller.NewReconciler(mgr.GetClient(), policies,
				remediationrequests.NewClient(mgr.GetClient()),
				validationrequests.NewClient(mgr.GetClient()), cc.Options.Remediation.CoolDown,
				cc.Options.Remediation.ActionPriority, clock.RealClock{}).SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newLifecycleController returns the lifecycle stage: its three reconcilers, and the cache of the test resources.
func newLifecycleController(_ context.Context, cc ControllerContext) (*Controller, error) {
	return &Controller{
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			namespace := cc.Options.Lifecycle.TestNamespace

			testCacheOptions := healthcache.TestObjectOptions(namespace)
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

			tests, err := validation.NewTests(ctx, cc.Tests, mgr.GetRESTMapper())
			if err != nil {
				return fmt.Errorf("failed to prepare the ValidationTests: %w", err)
			}

			if err := validation.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), testCache, tests,
				namespace, cc.ReadinessCriteria).SetupWithManager(ctx, mgr); err != nil {
				return fmt.Errorf("failed to register the %s reconciler: %w", validation.Name, err)
			}

			newNodes, err := newnode.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), cc.LifecyclePolicies, cc.Tests,
				cc.Options.Lifecycle.NewNodeGateTaint, cc.Options.Lifecycle.NewNodeBatchPeriod)
			if err != nil {
				return fmt.Errorf("failed to create the %s reconciler: %w", newnode.Name, err)
			}

			if err := newNodes.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the %s reconciler: %w", newnode.Name, err)
			}

			if err := newnode.NewGateReconciler(mgr.GetClient(), mgr.GetAPIReader(),
				cc.Options.Lifecycle.NewNodeGateTaint, cc.ReadinessCriteria).SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the %s reconciler: %w", newnode.GateName, err)
			}

			return nil
		},
	}, nil
}

// newPreflightController returns the controller of the gang ConfigMaps, with the gang discoveries of the manager.
func newPreflightController(_ context.Context, cc ControllerContext) (*Controller, error) {
	discoverers, err := gang.NewDiscoverers(cc.LifecyclePolicies)
	if err != nil {
		return nil, fmt.Errorf("failed to read the gang discoveries of the Preflight rules: %w", err)
	}

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			if err := gang.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetRESTMapper(),
				discoverers).SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newIncidentController returns the incident controller: the TTL rules, the resolve, the copies, the Node writes.
func newIncidentController(ctx context.Context, cc ControllerContext) (*Controller, error) {
	agent, err := agentOf(ctx, cc.Clientset)
	if err != nil {
		return nil, fmt.Errorf("failed to find the agent of the copies: %w", err)
	}

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			if err := incidentcontroller.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(),
				cc.Options.Incident.IncidentTTL, clock.RealClock{}, agent).SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// agentOf returns the service account of clientset as namespace/name, from a SelfSubjectReview, or empty for a user.
func agentOf(ctx context.Context, clientset kubernetes.Interface) (string, error) {
	review, err := clientset.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{},
		metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to create the SelfSubjectReview: %w", err)
	}

	username := review.Status.UserInfo.Username
	if namespace, name, err := serviceaccount.SplitUsername(username); err == nil {
		klog.FromContext(ctx).Info("Read the agent of the copies of the escalations", "agent", namespace+"/"+name)

		return namespace + "/" + name, nil
	}

	klog.FromContext(ctx).Info("The controller is not a service account, so it cannot copy the impacts of the "+
		"escalations", "user", username)

	return "", nil
}
