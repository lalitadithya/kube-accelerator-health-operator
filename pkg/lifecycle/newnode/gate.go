package newnode

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// GateName is the name of the gate reconciler in the logs and the metrics. Its writes have the field manager Name.
const GateName = "gate"

// GateReconciler removes the gate taint of a new Node after its ValidationRequest succeeds, and records the result.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.releaseNodesFromSuccessfulRequest
type GateReconciler struct {
	// client reads the Nodes, the ValidationRequests and the ResourceSlices from the cache, and writes the Nodes.
	client client.Client
	// reader reads a ValidationRequest that the cache does not have from the API server.
	reader client.Reader
	// gate is the taint that the kubelet sets on a new Node, or nil with no NewNode rule.
	gate *corev1.Taint
	// criteria are the readiness criteria that a node meets before it loses the gate taint.
	criteria *readiness.Criteria
}

// NewGateReconciler returns the reconciler of the gate taint with the readiness criteria, or with none for nil.
func NewGateReconciler(c client.Client, reader client.Reader, gate *corev1.Taint,
	criteria *readiness.Criteria) *GateReconciler {
	if criteria == nil {
		criteria = &readiness.Criteria{}
	}

	return &GateReconciler{client: c, reader: reader, gate: gate, criteria: criteria}
}

// SetupWithManager registers the reconciler with mgr, for the Nodes that it follows and the changes of their inputs.
func (r *GateReconciler) SetupWithManager(mgr ctrl.Manager) error {
	controllerManager := ctrl.NewControllerManagedBy(mgr).
		Named(GateName).
		For(&corev1.Node{}, builder.WithPredicates(predicate.Funcs{
			CreateFunc:  func(e event.CreateEvent) bool { return r.follows(e.Object) },
			UpdateFunc:  func(e event.UpdateEvent) bool { return r.follows(e.ObjectOld) || r.follows(e.ObjectNew) },
			DeleteFunc:  func(event.DeleteEvent) bool { return false },
			GenericFunc: func(event.GenericEvent) bool { return false },
		})).
		Watches(&v1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(requestToNodes))

	if r.criteria.ResourceSlices.Enabled {
		controllerManager = controllerManager.Watches(&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(gatedNodeOfSlice(r.client, r.gate)),
			builder.WithPredicates(healthcache.ResourceSliceDriverPredicate(r.criteria.ResourceSlices.Drivers)))
	}

	if err := controllerManager.Complete(stage.TracedBy(GateName, r.traceParent, r)); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// traceParent returns the Node of req, and the ValidationRequest that it names, which holds the trace context.
func (r *GateReconciler) traceParent(ctx context.Context, req reconcile.Request) (client.Object, client.Object) {
	node := &corev1.Node{}
	if err := r.client.Get(ctx, req.NamespacedName, node); err != nil {
		return nil, nil
	}

	requestName, named := requestOf(newNodeCondition(node))
	if !named {
		return node, nil
	}

	validationRequest := &v1alpha1.ValidationRequest{}
	if err := r.client.Get(ctx, client.ObjectKey{Name: requestName}, validationRequest); err != nil {
		return node, nil
	}

	return node, validationRequest
}

// follows reports whether obj is a Node with the gate taint, or with the condition NewNodeValidated Unknown.
func (r *GateReconciler) follows(obj client.Object) bool {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return false
	}

	condition := newNodeCondition(node)

	return hasTaint(node, r.gate) || (condition != nil && condition.Status == corev1.ConditionUnknown)
}

// requestToNodes returns the requests of the Nodes that own a NewNode ValidationRequest.
func requestToNodes(_ context.Context, obj client.Object) []reconcile.Request {
	validationRequest, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok || validationRequest.Spec.Trigger != v1alpha1.ValidationTriggerNewNode {
		return nil
	}

	var requests []reconcile.Request

	for _, owner := range validationRequest.OwnerReferences {
		if owner.APIVersion == corev1.SchemeGroupVersion.String() && owner.Kind == "Node" {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKey{Name: owner.Name}})
		}
	}

	return requests
}

// Reconcile runs one pass on the Node of req: it removes the gate taint after the success of its request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.releaseNodesOnCompletion
func (r *GateReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	node := &corev1.Node{}
	if err := r.client.Get(ctx, req.NamespacedName, node); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Node: %w", err))
	}

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	requestName, proceed, err := r.checkPreconditions(ctx, node)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the preconditions: %w", err)
	}

	if !proceed {
		return reconcile.Result{}, nil
	}

	ctx = klog.NewContext(ctx, klog.FromContext(ctx).WithValues("validationRequest", requestName))

	ctx = tracing.Step(ctx, tracing.StepDecide)

	released := r.planGateRemoval(node)

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, requeueAfter, err := r.applyGateRemoval(ctx, node, requestName, released)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to apply the removal of the gate taint: %w", err)
	}

	if condition != nil && !sameResult(newNodeCondition(node), condition) {
		ctx = tracing.Step(ctx, tracing.StepPersistCondition)

		if err := r.persistCondition(ctx, node, condition); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to persist the condition: %w", err)
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// checkPreconditions returns the request that NewNodeValidated names, and skips a Node with no condition or a result.
func (r *GateReconciler) checkPreconditions(ctx context.Context, node *corev1.Node) (string, bool, error) {
	logger := klog.FromContext(ctx)
	condition := newNodeCondition(node)

	switch {
	case condition == nil:
		logger.V(4).Info("Skipped the Node: it has no condition NewNodeValidated")

		return "", false, nil
	case condition.Status != corev1.ConditionUnknown:
		logger.V(4).Info("Skipped the Node: its condition NewNodeValidated has the result of its request",
			"status", condition.Status)

		return "", false, nil
	}

	requestName, named := requestOf(condition)
	if !named {
		return "", false, fmt.Errorf("the condition %s names no ValidationRequest: %q",
			v1alpha1.NodeConditionNewNodeValidated, condition.Message)
	}

	return requestName, true, nil
}

// requestOf returns the ValidationRequest that the message of condition names, and whether it names one.
func requestOf(condition *corev1.NodeCondition) (string, bool) {
	if condition == nil {
		return "", false
	}

	rest, found := strings.CutPrefix(condition.Message, conditionMessagePrefix)
	requestName, _, named := strings.Cut(rest, ":")

	return requestName, found && named && requestName != ""
}

// sameResult reports whether cached has the status, the reason and the message of condition.
func sameResult(cached, condition *corev1.NodeCondition) bool {
	return cached != nil && cached.Status == condition.Status && cached.Reason == condition.Reason &&
		cached.Message == condition.Message
}

// persistCondition applies condition as NewNodeValidated of the Node with its UID, and keeps the last transition time.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: setNodeCondition
func (r *GateReconciler) persistCondition(ctx context.Context, node *corev1.Node,
	condition *corev1.NodeCondition) error {
	transition := metav1.Now()
	if cached := newNodeCondition(node); cached != nil && cached.Status == condition.Status {
		transition = cached.LastTransitionTime
	}

	apply := corev1ac.Node(node.Name).WithUID(node.UID).WithStatus(corev1ac.NodeStatus().WithConditions(
		corev1ac.NodeCondition().
			WithType(v1alpha1.NodeConditionNewNodeValidated).
			WithStatus(condition.Status).
			WithReason(condition.Reason).
			WithMessage(condition.Message).
			WithLastHeartbeatTime(metav1.Now()).
			WithLastTransitionTime(transition)))

	if err := r.client.Status().Apply(ctx, apply, client.FieldOwner(Name), client.ForceOwnership); err != nil {
		return fmt.Errorf("failed to apply the condition %s to the Node %s: %w", v1alpha1.NodeConditionNewNodeValidated,
			node.Name, err)
	}

	klog.FromContext(ctx).Info("Applied the condition NewNodeValidated", "status", condition.Status,
		"reason", condition.Reason, "message", condition.Message)

	return nil
}
