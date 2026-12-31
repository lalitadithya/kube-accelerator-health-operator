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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	incidentreportcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentreport/controller"
	logcollectorcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/controller"
	logcollectorpod "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/pod"
	newnodecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode/controller"
	newnodegate "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode/gate"
	preflightcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/gang"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	validationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/validation/controller"
)

// NewControllerDescriptors returns the constructor of each controller, by the name that --controllers takes.
// Kubernetes: cmd/kube-controller-manager/app/controllermanager.go: NewControllerDescriptors
func NewControllerDescriptors() map[string]ControllerConstructor {
	return map[string]ControllerConstructor{
		sharedtypes.QuarantineController:     newQuarantineController,
		sharedtypes.DrainerController:        newDrainerController,
		sharedtypes.LogCollectorController:   newLogCollectorController,
		sharedtypes.RemediationController:    newRemediationController,
		sharedtypes.ValidationController:     newValidationController,
		sharedtypes.NewNodeController:        newNewNodeController,
		sharedtypes.NewNodeGateController:    newNewNodeGateController,
		sharedtypes.PreflightController:      newPreflightController,
		sharedtypes.IncidentController:       newIncidentController,
		sharedtypes.IncidentReportController: newIncidentReportController,
	}
}

// newQuarantineController returns the quarantine stage and the load of the circuit breakers at the leader start.
func newQuarantineController(_ context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	policies := controllerContext.Policies

	return func(_ context.Context, mgr ctrl.Manager) error {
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
	}, nil
}

// newDrainerController returns the drain stage, with the PipelinePolicies and the device kinds of the manager.
func newDrainerController(ctx context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	policies := controllerContext.Policies
	kinds := controllerContext.DeviceKinds

	if err := evaluator.CompilePolicies(ctx, policies, kinds); err != nil {
		return nil, fmt.Errorf("failed to compile the drain policies: %w", err)
	}

	return func(ctx context.Context, mgr ctrl.Manager) error {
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
	}, nil
}

// newLogCollectorController returns the log collection stage, with the policies and the pod file that it reads now.
func newLogCollectorController(_ context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	pod, err := logcollectorpod.Load(controllerContext.Options.LogCollector.PodFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load the log collector pod: %w", err)
	}

	policies := controllerContext.Policies
	namespace := controllerContext.Options.LogCollector.Namespace

	return func(_ context.Context, mgr ctrl.Manager) error {
		reconciler := logcollectorcontroller.NewReconciler(mgr.GetClient(), policies, pod, namespace, clock.RealClock{})
		if err := reconciler.SetupWithManager(mgr); err != nil {
			return fmt.Errorf("failed to register the reconciler: %w", err)
		}

		return nil
	}, nil
}

// newRemediationController returns the remediation stage, which also validates, with the policies of the manager.
func newRemediationController(_ context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	policies := controllerContext.Policies

	return func(_ context.Context, mgr ctrl.Manager) error {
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
	}, nil
}

// newValidationController returns the validation controller: the reconciler of the ValidationRequests.
func newValidationController(_ context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	validationOptions := controllerContext.Options.Validation

	return func(ctx context.Context, mgr ctrl.Manager) error {
		reconciler := validationcontroller.NewReconciler(
			mgr.GetClient(),
			mgr.GetCache(),
			mgr.GetAPIReader(),
			controllerContext.ValidationTests,
			validationOptions.TestNamespace,
			controllerContext.ReadinessCriteria,
		)
		if err := reconciler.SetupWithManager(ctx, mgr); err != nil {
			return fmt.Errorf("failed to register the reconciler: %w", err)
		}

		return nil
	}, nil
}

// newNewNodeController returns the newnode controller: the batches of the new Nodes and their ValidationRequests.
func newNewNodeController(_ context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	newNodeOptions := controllerContext.Options.NewNode

	return func(_ context.Context, mgr ctrl.Manager) error {
		reconciler, err := newnodecontroller.NewReconciler(
			mgr.GetClient(),
			mgr.GetAPIReader(),
			controllerContext.LifecyclePolicies,
			controllerContext.ValidationTests,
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
	}, nil
}

// newNewNodeGateController returns the newnodegate controller: the removal of the gate taint of the new Nodes.
func newNewNodeGateController(_ context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	return func(_ context.Context, mgr ctrl.Manager) error {
		reconciler := newnodegate.NewReconciler(
			mgr.GetClient(),
			mgr.GetAPIReader(),
			controllerContext.Options.NewNode.GateTaint,
			controllerContext.ReadinessCriteria,
		)
		if err := reconciler.SetupWithManager(mgr); err != nil {
			return fmt.Errorf("failed to register the reconciler: %w", err)
		}

		return nil
	}, nil
}

// newPreflightController returns the controller of the gang ConfigMaps, with the gang discoveries of the manager.
func newPreflightController(_ context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	discoverers, err := gang.NewDiscoverers(controllerContext.LifecyclePolicies)
	if err != nil {
		return nil, fmt.Errorf("failed to read the gang discoveries of the Preflight rules: %w", err)
	}

	return func(_ context.Context, mgr ctrl.Manager) error {
		reconciler := preflightcontroller.NewReconciler(
			mgr.GetClient(),
			mgr.GetAPIReader(),
			mgr.GetRESTMapper(),
			discoverers,
		)
		if err := reconciler.SetupWithManager(mgr); err != nil {
			return fmt.Errorf("failed to register the reconciler: %w", err)
		}

		return nil
	}, nil
}

// newIncidentController returns the incident controller: the TTL rules, the resolve and the copies.
func newIncidentController(ctx context.Context, controllerContext ControllerContext) (ControllerSetup, error) {
	agent, err := agentOf(ctx, controllerContext.Clientset)
	if err != nil {
		return nil, fmt.Errorf("failed to find the agent of the copies: %w", err)
	}

	incidentOptions := controllerContext.Options.Incident

	return func(_ context.Context, mgr ctrl.Manager) error {
		reconciler := incidentcontroller.NewReconciler(
			mgr.GetClient(),
			incidentOptions.IncidentTTL,
			clock.RealClock{},
			agent,
		)
		if err := reconciler.SetupWithManager(mgr); err != nil {
			return fmt.Errorf("failed to register the reconciler: %w", err)
		}

		return nil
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

// newIncidentReportController returns the incidentreport controller: the reaper of the IncidentReports of the history.
func newIncidentReportController(_ context.Context, _ ControllerContext) (ControllerSetup, error) {
	return func(_ context.Context, mgr ctrl.Manager) error {
		reconciler, err := incidentreportcontroller.NewReconciler(mgr.GetClient(), clock.RealClock{})
		if err != nil {
			return fmt.Errorf("failed to create the reconciler: %w", err)
		}

		if err := reconciler.SetupWithManager(mgr); err != nil {
			return fmt.Errorf("failed to register the reconciler: %w", err)
		}

		return nil
	}, nil
}
