package gate

import (
	"context"
	"errors"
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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	newnodenode "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode/node"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Reconciler removes the gate taint of a new Node after its ValidationRequest succeeds, and records the result.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_nodes.go: ValidationRequestReconciler.releaseNodesFromSuccessfulRequest
type Reconciler struct {
	// client reads the Nodes, the ValidationRequests and the ResourceSlices from the cache, and writes the Nodes.
	client client.Client
	// apiReader reads a ValidationRequest that the cache does not have from the API server.
	apiReader client.Reader
	// gate is the taint that the kubelet sets on a new Node, or nil with no NewNode rule.
	gate *corev1.Taint
	// criteria are the readiness criteria that a node meets before it loses the gate taint.
	criteria *readiness.Criteria
}

// NewReconciler returns the reconciler of the gate taint with the readiness criteria, or with none for nil.
func NewReconciler(
	kubeClient client.Client,
	apiReader client.Reader,
	gate *corev1.Taint,
	criteria *readiness.Criteria,
) *Reconciler {
	if criteria == nil {
		criteria = &readiness.Criteria{}
	}

	return &Reconciler{
		client:    kubeClient,
		apiReader: apiReader,
		gate:      gate,
		criteria:  criteria,
	}
}

// SetupWithManager registers the reconciler with mgr, for the Nodes that it follows and the changes of their inputs.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	followedNodes := predicate.Funcs{
		CreateFunc: func(createEvent event.CreateEvent) bool {
			return r.follows(createEvent.Object)
		},
		UpdateFunc: func(updateEvent event.UpdateEvent) bool {
			return r.follows(updateEvent.ObjectOld) || r.follows(updateEvent.ObjectNew)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	controllerBuilder := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.NewNodeGateController).
		For(&corev1.Node{}, builder.WithPredicates(followedNodes)).
		Watches(&incidentv1alpha1.ValidationRequest{}, handler.EnqueueRequestsFromMapFunc(validationRequestToNodes))

	if r.criteria.ResourceSlices.Enabled {
		controllerBuilder = controllerBuilder.Watches(
			&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(newnodenode.GatedNodeOfSlice(r.client, r.gate)),
			builder.WithPredicates(healthcache.ResourceSliceDriverPredicate(r.criteria.ResourceSlices.Drivers)),
		)
	}

	withEvents := events.Wrap(
		eventReason,
		&corev1.Node{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.NewNodeGateController),
		r,
	)
	traced := stage.TracedBy(sharedtypes.NewNodeGateController, r.traceParent, withEvents)

	if err := controllerBuilder.Complete(traced); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// traceParent returns the Node of req, and the ValidationRequest that it names, which holds the trace context.
func (r *Reconciler) traceParent(ctx context.Context, req reconcile.Request) (client.Object, client.Object) {
	node := &corev1.Node{}
	if err := r.client.Get(ctx, req.NamespacedName, node); err != nil {
		return nil, nil
	}

	validationRequestName, named := validationRequestOf(newnodenode.ValidatedCondition(node))
	if !named {
		return node, nil
	}

	validationRequest := &incidentv1alpha1.ValidationRequest{}
	key := client.ObjectKey{Name: validationRequestName}

	if err := r.client.Get(ctx, key, validationRequest); err != nil {
		return node, nil
	}

	return node, validationRequest
}

// follows reports whether obj is a Node with the gate taint, or with the condition NewNodeValidated Unknown.
func (r *Reconciler) follows(obj client.Object) bool {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return false
	}

	condition := newnodenode.ValidatedCondition(node)
	gated := newnodenode.HasTaint(node, r.gate)
	conditionUnknown := condition != nil && condition.Status == corev1.ConditionUnknown

	return gated || conditionUnknown
}

// validationRequestToNodes returns the requests of the Nodes that own a NewNode ValidationRequest.
func validationRequestToNodes(_ context.Context, obj client.Object) []reconcile.Request {
	validationRequest, ok := obj.(*incidentv1alpha1.ValidationRequest)

	isNewNodeRequest := ok && validationRequest.Spec.Trigger == incidentv1alpha1.ValidationTriggerNewNode
	if !isNewNodeRequest {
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

// Reconcile runs one reconcile on the Node of req: it removes the gate taint after the success of its request.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller.go: ValidationRequestReconciler.releaseNodesOnCompletion
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = klog.NewContext(ctx, klog.FromContext(ctx).WithValues("node", req.Name))

	node := &corev1.Node{}
	if err := r.client.Get(ctx, req.NamespacedName, node); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Node: %w", err))
	}

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	validationRequestName, proceed, err := r.checkPreconditions(ctx, node)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to check the preconditions: %w", err)
	}

	if !proceed {
		return reconcile.Result{}, nil
	}

	ctx = klog.NewContext(ctx, klog.FromContext(ctx).WithValues("validationRequest", validationRequestName))

	ctx = tracing.Step(ctx, tracing.StepDecide)

	released := r.planGateRemoval(node)

	ctx = tracing.Step(ctx, tracing.StepExecute)

	condition, requeueAfter, applyErr := r.applyGateRemoval(ctx, node, validationRequestName, released)
	if applyErr != nil {
		applyErr = fmt.Errorf("failed to apply the removal of the gate taint: %w", applyErr)
		condition = resultCondition(
			corev1.ConditionUnknown,
			incidentv1alpha1.ReasonInProgress,
			validationRequestName,
			applyErr.Error(),
		)
	}

	tracing.EndStep(ctx, applyErr)

	if condition != nil && !sameResult(newnodenode.ValidatedCondition(node), condition) {
		ctx = tracing.Step(ctx, tracing.StepPersistCondition)

		if err := r.persistCondition(ctx, node, condition); err != nil {
			return reconcile.Result{}, errors.Join(fmt.Errorf("failed to persist the condition: %w", err), applyErr)
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, applyErr
}

// checkPreconditions returns the request that NewNodeValidated names, and skips a Node with no condition or a result.
func (r *Reconciler) checkPreconditions(ctx context.Context, node *corev1.Node) (string, bool, error) {
	logger := klog.FromContext(ctx)
	condition := newnodenode.ValidatedCondition(node)

	switch {
	case condition == nil:
		logger.V(4).Info("Skipped the Node: it has no condition NewNodeValidated")

		return "", false, nil
	case condition.Status != corev1.ConditionUnknown:
		logger.V(4).Info("Skipped the Node: its condition NewNodeValidated has the result of its request",
			"status", condition.Status)

		return "", false, nil
	}

	validationRequestName, named := validationRequestOf(condition)
	if !named {
		return "", false, fmt.Errorf(
			"the condition %s names no ValidationRequest: %q",
			incidentv1alpha1.NodeConditionNewNodeValidated,
			condition.Message,
		)
	}

	return validationRequestName, true, nil
}

// validationRequestOf returns the ValidationRequest that the message of condition names, and whether it names one.
func validationRequestOf(condition *corev1.NodeCondition) (string, bool) {
	if condition == nil {
		return "", false
	}

	rest, found := strings.CutPrefix(condition.Message, newnodenode.ConditionMessagePrefix)
	validationRequestName, _, named := strings.Cut(rest, ":")

	return validationRequestName, found && named && validationRequestName != ""
}

// sameResult reports whether cached has the status, the reason and the message of condition.
func sameResult(cached, condition *corev1.NodeCondition) bool {
	if cached == nil {
		return false
	}

	return cached.Status == condition.Status && cached.Reason == condition.Reason && cached.Message == condition.Message
}

// persistCondition applies condition as NewNodeValidated of the Node with its UID, and keeps the last transition time.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: setNodeCondition
func (r *Reconciler) persistCondition(
	ctx context.Context,
	node *corev1.Node,
	condition *corev1.NodeCondition,
) error {
	transition := metav1.Now()
	if cached := newnodenode.ValidatedCondition(node); cached != nil && cached.Status == condition.Status {
		transition = cached.LastTransitionTime
	}

	appliedCondition := corev1ac.NodeCondition().
		WithType(incidentv1alpha1.NodeConditionNewNodeValidated).
		WithStatus(condition.Status).
		WithReason(condition.Reason).
		WithMessage(condition.Message).
		WithLastHeartbeatTime(metav1.Now()).
		WithLastTransitionTime(transition)

	nodeApply := corev1ac.Node(node.Name).
		WithUID(node.UID).
		WithStatus(corev1ac.NodeStatus().WithConditions(appliedCondition))

	err := r.client.Status().Apply(
		ctx,
		nodeApply,
		client.FieldOwner(sharedtypes.NewNodeGateController),
		client.ForceOwnership,
	)
	if err != nil {
		return fmt.Errorf(
			"failed to apply the condition %s to the Node %s: %w",
			incidentv1alpha1.NodeConditionNewNodeValidated,
			node.Name,
			err,
		)
	}

	klog.FromContext(ctx).Info("Applied the condition NewNodeValidated",
		"status", condition.Status,
		"reason", condition.Reason,
		"message", condition.Message)

	return nil
}
