package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	newnodenode "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode/node"
	readiness "github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// Reconciler puts the new Nodes into batches, and creates one ValidationRequest for each batch.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler
type Reconciler struct {
	// client reads the Nodes and the ValidationRequests from the cache, creates the requests, and applies the conditions.
	client client.Client
	// policies are the LifecyclePolicies that the controller-manager read at its start.
	policies *lifecyclepolicy.Policies
	// rules are the NewNode rules of policies, by their names.
	rules map[string]lifecyclepolicy.Rule
	// gate is the taint that the kubelet sets on a new Node, or nil with no NewNode rule.
	gate *corev1.Taint
	// batchPeriod is the time of a batch, or 0 for a batch of one node that ends at once.
	batchPeriod time.Duration
	// fields are the fields of a Node that the NewNode rules read, with the labels of their groupBy.
	fields celrule.NodeFields
	// resourceSlices is what the NewNode rules read of the ResourceSlices of a node.
	resourceSlices celrule.ResourceSliceWatch

	// batches holds the pending batch of each rule and group of new nodes.
	batches map[batchKey]*pendingBatch
}

// NewReconciler returns the reconciler of the NewNode rules of policies, or an error for each rule that it cannot run.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NewNodeValidationReconciler
func NewReconciler(
	kubeClient client.Client,
	policies *lifecyclepolicy.Policies,
	tests *validationtests.Tests,
	gate *corev1.Taint,
	batchPeriod time.Duration,
) (*Reconciler, error) {
	reconciler := &Reconciler{
		client:      kubeClient,
		policies:    policies,
		rules:       map[string]lifecyclepolicy.Rule{},
		gate:        gate,
		batchPeriod: batchPeriod,
	}

	var (
		errs        []error
		expressions []string
	)

	for _, rule := range lifecyclepolicy.Rules(policies, incidentv1alpha1.LifecycleTriggerNewNode) {
		reconciler.rules[rule.Name] = rule
		errs = append(errs, reconciler.checkRule(rule, tests))

		for _, nodeRule := range slices.Concat(rule.Match.All, rule.Match.Any) {
			expressions = append(expressions, nodeRule.Expression)
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to check the NewNode rules: %w", err)
	}

	reconciler.fields = celrule.ReadNodeFields(expressions, celrule.CriteriaOptions()...)

	for _, rule := range reconciler.rules {
		if rule.GroupBy != "" {
			reconciler.fields.AddLabel(rule.GroupBy)
		}
	}

	watch, err := celrule.WatchResourceSlices(expressions)
	if err != nil {
		return nil, fmt.Errorf("failed to find the ResourceSlices that the NewNode rules read: %w", err)
	}

	reconciler.resourceSlices = watch

	return reconciler, nil
}

// checkRule returns an error for each test that cannot run on a batch, no gate taint, and a field outside the cache.
func (r *Reconciler) checkRule(rule lifecyclepolicy.Rule, tests *validationtests.Tests) error {
	var errs []error

	for _, test := range rule.Tests {
		errs = append(errs, r.checkTest(rule, test.Name, tests))
	}

	if r.gate == nil {
		errs = append(errs, fmt.Errorf(
			"the NewNode rule %s needs the gate taint of the new nodes (--new-node-gate-taint)",
			rule.Name,
		))
	}

	if rule.GroupBy != "" && r.batchPeriod == 0 {
		errs = append(errs, fmt.Errorf(
			"the NewNode rule %s groups the new nodes by the label %s, and needs a batch period (--new-node-batch-period)",
			rule.Name,
			rule.GroupBy,
		))
	}

	for _, nodeRule := range slices.Concat(rule.Match.All, rule.Match.Any) {
		uncached, err := celrule.UncachedField(nodeRule.Expression)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to check the fields that the NewNode rule %s reads: %w", rule.Name, err))
		} else if uncached != "" {
			errs = append(errs, fmt.Errorf("the NewNode rule %s reads %s, a field outside the cache", rule.Name, uncached))
		}
	}

	return errors.Join(errs...)
}

// checkTest returns an error for the test name of rule: of no file, that the controller cannot run, or too large.
func (r *Reconciler) checkTest(rule lifecyclepolicy.Rule, name string, tests *validationtests.Tests) error {
	found, reason := tests.Get(name)
	if found == nil {
		return fmt.Errorf("the NewNode rule %s names the ValidationTest %s, which no test file has", rule.Name, name)
	}

	if reason != "" {
		return fmt.Errorf(
			"the NewNode rule %s names the ValidationTest %s, which the validation controller cannot run: %s",
			rule.Name,
			name,
			reason,
		)
	}

	minimum := found.Spec.MinimumNodesPerBatch

	runOfOneNode := minimum > 1 && r.batchPeriod == 0
	if runOfOneNode {
		return fmt.Errorf(
			"the NewNode rule %s names the ValidationTest %s, which needs %d nodes in a run, and with no batch period "+
				"(--new-node-batch-period) each new node has a run of its own",
			rule.Name,
			name,
			minimum,
		)
	}

	if minimum > maxBatchNodes {
		return fmt.Errorf(
			"the NewNode rule %s names the ValidationTest %s, which needs %d nodes in a run, and a batch has at most %d",
			rule.Name,
			name,
			minimum,
			maxBatchNodes,
		)
	}

	return nil
}

// SetupWithManager registers the controller with mgr, with one worker, for the changes of the Nodes that it reads.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.SetupWithManager
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	controllerBuilder := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.NewNodeController).
		For(&corev1.Node{}, builder.WithPredicates(r.nodeChanges())).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1})

	if r.resourceSlices.Enabled {
		controllerBuilder = controllerBuilder.Watches(
			&resourcev1.ResourceSlice{},
			handler.EnqueueRequestsFromMapFunc(newnodenode.GatedNodeOfSlice(r.client, r.gate)),
			builder.WithPredicates(healthcache.ResourceSliceDriverPredicate(r.resourceSlices.Drivers)),
		)
	}

	withEvents := events.Wrap(
		eventReason,
		&corev1.Node{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.NewNodeController),
		r,
	)
	traced := stage.Traced[corev1.Node](sharedtypes.NewNodeController, mgr.GetCache(), withEvents)

	if err := controllerBuilder.Complete(traced); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// nodeChanges selects each deleted Node, and each new or changed Node with the gate taint, before or after a change.
func (r *Reconciler) nodeChanges() predicate.Predicate {
	if len(r.rules) == 0 {
		return predicate.Funcs{
			CreateFunc:  func(event.CreateEvent) bool { return false },
			UpdateFunc:  func(event.UpdateEvent) bool { return false },
			DeleteFunc:  func(event.DeleteEvent) bool { return false },
			GenericFunc: func(event.GenericEvent) bool { return false },
		}
	}

	return predicate.Funcs{
		CreateFunc: func(createEvent event.CreateEvent) bool {
			node, ok := createEvent.Object.(*corev1.Node)

			return ok && newnodenode.HasTaint(node, r.gate)
		},
		UpdateFunc: func(updateEvent event.UpdateEvent) bool {
			oldNode, oldOK := updateEvent.ObjectOld.(*corev1.Node)
			newNode, newOK := updateEvent.ObjectNew.(*corev1.Node)

			if !oldOK || !newOK {
				return false
			}

			gated := newnodenode.HasTaint(oldNode, r.gate) || newnodenode.HasTaint(newNode, r.gate)

			return gated && r.changed(oldNode, newNode)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// changed reports whether the gate taint, NewNodeValidated, or a field that the NewNode rules read differs.
func (r *Reconciler) changed(oldNode, newNode *corev1.Node) bool {
	gateChanged := newnodenode.HasTaint(oldNode, r.gate) != newnodenode.HasTaint(newNode, r.gate)
	conditionChanged := !apiequality.Semantic.DeepEqual(
		newnodenode.ValidatedCondition(oldNode),
		newnodenode.ValidatedCondition(newNode),
	)

	return gateChanged || conditionChanged || r.fields.Changed(oldNode, newNode)
}

// Reconcile adds the Node of req to its batch or removes it, ends each batch that is due, and requeues the Node.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.Reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx = tracing.Step(ctx, tracing.StepDecide)

	requeue, err := r.reconcileNode(ctx, req)
	tracing.EndStep(ctx, err)

	ctx = tracing.Step(ctx, tracing.StepExecute)

	r.flushExpiredBatches(ctx)

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to reconcile the Node: %w", err)
	}

	if key, ok := r.pendingBatchOf(req.Name); ok {
		requeue = r.untilBatchWake(key)
	}

	return reconcile.Result{RequeueAfter: requeue}, nil
}

// reconcileNode adds the Node of req to the batch of its rule and group, or removes it, and returns the time of a wait.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.reconcileNode
func (r *Reconciler) reconcileNode(ctx context.Context, req reconcile.Request) (time.Duration, error) {
	var node corev1.Node
	if err := r.client.Get(ctx, req.NamespacedName, &node); err != nil {
		if apierrors.IsNotFound(err) {
			r.removeNodeFromPendingBatch(ctx, req.Name, true)

			return 0, nil
		}

		return 0, fmt.Errorf("failed to read the Node %s: %w", req.Name, err)
	}

	rule, eligible, err := r.isNodeEligibleForBatch(ctx, &node)
	if err != nil {
		r.removeNodeFromPendingBatch(ctx, node.Name, false)

		return 0, fmt.Errorf("failed to check the Node %s: %w", node.Name, err)
	}

	if !eligible {
		r.removeNodeFromPendingBatch(ctx, node.Name, false)

		return 0, nil
	}

	return r.addNodeToPendingBatch(ctx, &node, r.batchKeyForNode(&node, rule)), nil
}

// isNodeEligibleForBatch returns the NewNode rule of a node with the gate taint and no condition NewNodeValidated.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.isNodeEligibleForBatch
func (r *Reconciler) isNodeEligibleForBatch(
	ctx context.Context,
	node *corev1.Node,
) (lifecyclepolicy.Rule, bool, error) {
	logger := klog.FromContext(ctx).WithValues("node", node.Name)

	if !newnodenode.HasTaint(node, r.gate) {
		logger.V(4).Info("The Node has no gate taint, so it is not a new node")

		return lifecyclepolicy.Rule{}, false, nil
	}

	if newnodenode.ValidatedCondition(node) != nil {
		logger.V(4).Info("The Node has the condition NewNodeValidated, so it has its ValidationRequest")

		return lifecyclepolicy.Rule{}, false, nil
	}

	var resourceSlices []resourcev1.ResourceSlice

	if r.resourceSlices.Enabled {
		var err error

		resourceSlices, err = readiness.ResourceSlicesOf(ctx, r.client, node.Name)
		if err != nil {
			return lifecyclepolicy.Rule{}, false, fmt.Errorf("failed to read the ResourceSlices of the node: %w", err)
		}
	}

	input := ruleset.Input{Node: node, ResourceSlices: resourceSlices}

	rule, matched, err := lifecyclepolicy.Decide(ctx, r.policies, incidentv1alpha1.LifecycleTriggerNewNode, input)
	if err != nil {
		return lifecyclepolicy.Rule{}, false, fmt.Errorf("failed to evaluate the NewNode rules: %w", err)
	}

	if !matched {
		logger.V(4).Info("No NewNode rule matches the Node")
	}

	return rule, matched, nil
}
