package app

import (
	"context"
	"fmt"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/gang"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	logcollectorcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validation"
)

// ControllerContext is what the constructor of a controller gets.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: ControllerContext
type ControllerContext struct {
	// Options are the options of the process, with the configuration of each controller.
	Options options.CompletedOptions

	// Clientset is the typed client of the controller.
	Clientset kubernetes.Interface

	// Policies are the PipelinePolicies that the manager read once, when the process started.
	Policies *pipelinepolicy.Policies

	// LifecyclePolicies are the LifecyclePolicies that the manager read once, when the process started.
	LifecyclePolicies *lifecyclepolicy.Policies

	// DeviceKinds are the device kinds of the node-agent, which the manager read when the process started.
	DeviceKinds incidentv1alpha1.DeviceKinds

	// Tests are the ValidationTests by name, which the manager read from their files when the process started.
	Tests map[string]*incidentv1alpha1.ValidationTest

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
type ControllerConstructor func(ctx context.Context, controllerContext ControllerContext) (*Controller, error)

// NewControllerDescriptors returns the constructor of each controller, by the name that --controllers takes.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: NewControllerDescriptors
func NewControllerDescriptors() map[string]ControllerConstructor {
	return map[string]ControllerConstructor{
		options.Quarantine:   newQuarantineController,
		options.Drainer:      newDrainerController,
		options.LogCollector: newLogCollectorController,
		options.Remediation:  newRemediationController,
		options.Validation:   newValidationController,
		options.NewNode:      newNewNodeController,
		options.NewNodeGate:  newNewNodeGateController,
		options.Preflight:    newPreflightController,
		options.Incident:     newIncidentController,
	}
}

// newQuarantineController returns the quarantine stage and the load of the circuit breakers at the leader start.
func newQuarantineController(_ context.Context, controllerContext ControllerContext) (*Controller, error) {
	policies := controllerContext.Policies

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			clientset := controllerContext.Clientset
			namespace := controllerContext.Options.LeaderElection.ResourceNamespace

			loader := &breaker.Loader{
				Config: breaker.Config{
					Policies:   policies,
					ConfigMaps: clientset.CoreV1().ConfigMaps(namespace),
					APIReader:  mgr.GetAPIReader(),
					Cache:      mgr.GetCache(),
				},
			}
			if err := mgr.Add(loader); err != nil {
				return fmt.Errorf("failed to add the load of the circuit breakers: %w", err)
			}

			reconciler := quarantinecontroller.NewReconciler(mgr.GetClient(), clientset.CoreV1().Nodes(), policies)
			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newDrainerController returns the drain stage, with the PipelinePolicies and the device kinds of the manager.
func newDrainerController(ctx context.Context, controllerContext ControllerContext) (*Controller, error) {
	policies := controllerContext.Policies
	kinds := controllerContext.DeviceKinds

	if err := evaluator.CompileSections(ctx, policies, kinds); err != nil {
		return nil, fmt.Errorf("failed to compile the drain sections: %w", err)
	}

	return &Controller{
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			if len(kinds) > 0 {
				klog.FromContext(ctx).Info("Read the device kinds of the node-agent: a drain for the failures "+
					"of devices moves only their pods",
					"kinds", len(kinds))
			}

			clientset := controllerContext.Clientset
			drainEvaluator := evaluator.NewNodeDrainEvaluator(
				policies,
				mgr.GetClient(),
				clientset,
				kinds,
				controllerContext.Options.Drainer.EvictionTimeout,
				controllerContext.Options.Drainer.NotReadyTimeout,
				controllerContext.Options.Validation.TestNamespace,
			)

			reconciler := drainercontroller.NewReconciler(
				mgr.GetClient(),
				clientset,
				kinds,
				drainEvaluator,
				policies,
				controllerContext.Options.Drainer.Namespace,
			)
			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newLogCollectorController returns the log collection stage, with the policies and the pod file that it reads now.
func newLogCollectorController(_ context.Context, controllerContext ControllerContext) (*Controller, error) {
	pod, err := logcollectorcontroller.LoadPod(controllerContext.Options.LogCollector.PodFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load the log collector pod: %w", err)
	}

	policies := controllerContext.Policies
	namespace := controllerContext.Options.LogCollector.Namespace

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			reconciler := logcollectorcontroller.NewReconciler(mgr.GetClient(), policies, pod, namespace, clock.RealClock{})
			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newRemediationController returns the remediation stage, which also validates, with the policies of the manager.
func newRemediationController(_ context.Context, controllerContext ControllerContext) (*Controller, error) {
	policies := controllerContext.Policies

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			remediation := controllerContext.Options.Remediation

			reconciler := remediationcontroller.NewReconciler(
				mgr.GetClient(),
				policies,
				remediation.CoolDown,
				remediation.ActionPriority,
				clock.RealClock{},
			)
			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newValidationController returns the validation controller: the reconciler of the ValidationRequests.
func newValidationController(_ context.Context, controllerContext ControllerContext) (*Controller, error) {
	validationOptions := controllerContext.Options.Validation

	return &Controller{
		Setup: func(ctx context.Context, mgr ctrl.Manager) error {
			tests, err := validation.NewTests(ctx, controllerContext.Tests, mgr.GetRESTMapper())
			if err != nil {
				return fmt.Errorf("failed to prepare the ValidationTests: %w", err)
			}

			reconciler := validation.NewReconciler(
				mgr.GetClient(),
				mgr.GetAPIReader(),
				tests,
				validationOptions.TestNamespace,
				validationOptions.TestCheckPeriod,
				controllerContext.ReadinessCriteria,
			)
			if err := reconciler.SetupWithManager(ctx, mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newNewNodeController returns the newnode controller: the batches of the new Nodes and their ValidationRequests.
func newNewNodeController(_ context.Context, controllerContext ControllerContext) (*Controller, error) {
	newNodeOptions := controllerContext.Options.NewNode

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			reconciler, err := newnode.NewReconciler(
				mgr.GetClient(),
				mgr.GetAPIReader(),
				controllerContext.LifecyclePolicies,
				controllerContext.Tests,
				newNodeOptions.GateTaint,
				newNodeOptions.BatchPeriod,
			)
			if err != nil {
				return fmt.Errorf("failed to create the reconciler: %w", err)
			}

			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newNewNodeGateController returns the newnodegate controller: the removal of the gate taint of the new Nodes.
func newNewNodeGateController(_ context.Context, controllerContext ControllerContext) (*Controller, error) {
	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			reconciler := newnode.NewGateReconciler(
				mgr.GetClient(),
				mgr.GetAPIReader(),
				controllerContext.Options.NewNode.GateTaint,
				controllerContext.ReadinessCriteria,
			)
			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newPreflightController returns the controller of the gang ConfigMaps, with the gang discoveries of the manager.
func newPreflightController(_ context.Context, controllerContext ControllerContext) (*Controller, error) {
	discoverers, err := gang.NewDiscoverers(controllerContext.LifecyclePolicies)
	if err != nil {
		return nil, fmt.Errorf("failed to read the gang discoveries of the Preflight rules: %w", err)
	}

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			reconciler := gang.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetRESTMapper(), discoverers)
			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// newIncidentController returns the incident controller: the TTL rules, the resolve, the copies, the Node writes.
func newIncidentController(ctx context.Context, controllerContext ControllerContext) (*Controller, error) {
	agent, err := agentOf(ctx, controllerContext.Clientset)
	if err != nil {
		return nil, fmt.Errorf("failed to find the agent of the copies: %w", err)
	}

	incidentOptions := controllerContext.Options.Incident

	return &Controller{
		Setup: func(_ context.Context, mgr ctrl.Manager) error {
			reconciler := incidentcontroller.NewReconciler(
				mgr.GetClient(),
				mgr.GetAPIReader(),
				incidentOptions.IncidentTTL,
				clock.RealClock{},
				agent,
				incidentOptions.NodeConditions,
				incidentOptions.NodeStateLabel,
			)
			if err := reconciler.SetupWithManager(mgr); err != nil {
				return fmt.Errorf("failed to register the reconciler: %w", err)
			}

			return nil
		},
	}, nil
}

// agentOf returns the service account of clientset as namespace/name, from a SelfSubjectReview, or empty for a user.
func agentOf(ctx context.Context, clientset kubernetes.Interface) (string, error) {
	review, err := clientset.AuthenticationV1().
		SelfSubjectReviews().
		Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to create the SelfSubjectReview: %w", err)
	}

	username := review.Status.UserInfo.Username
	if namespace, name, err := serviceaccount.SplitUsername(username); err == nil {
		klog.FromContext(ctx).Info("Read the agent of the copies of the escalations", "agent", namespace+"/"+name)

		return namespace + "/" + name, nil
	}

	klog.FromContext(ctx).Info("The controller is not a service account, so it cannot copy the impacts of the escalations",
		"user", username)

	return "", nil
}
