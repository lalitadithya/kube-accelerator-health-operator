package newnode

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// requestPrefix is the prefix of the name of the ValidationRequest of a batch, before its end time in nanoseconds.
const requestPrefix = "newnode-"

// conditionMessagePrefix starts the message of NewNodeValidated, before the name of the ValidationRequest.
const conditionMessagePrefix = "Request "

// BatchSpanName is the name of the span of the end of a batch: the root of the trace of its ValidationRequest.
const BatchSpanName = Name + ".batch"

// tracerName is the name of the tracer of the ends of the batches.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/newnode"

// flushExpiredBatches ends each batch whose end time is past, and freezes a batch whose end fails until its retry.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.flushExpiredBatches
func (r *Reconciler) flushExpiredBatches(ctx context.Context) {
	now := time.Now()

	keys := slices.SortedFunc(maps.Keys(r.batches), func(a, b batchKey) int {
		return r.batches[a].endTime.Compare(r.batches[b].endTime)
	})

	for _, key := range keys {
		batch := r.batches[key]
		if !now.After(batch.endTime) || now.Before(batch.retryAt) {
			continue
		}

		if err := r.createValidationRequestForNewNodes(ctx, key); err != nil {
			batch.retryAt = time.Now().Add(newNodeBatchRetryDelay)

			klog.FromContext(ctx).Error(err, "Failed to end a batch of new nodes: the batch keeps its nodes until "+
				"the next try", append(r.groupValues(key), "retryDelay", newNodeBatchRetryDelay)...)
		}
	}
}

// createValidationRequestForNewNodes creates the ValidationRequest of the batch of key, marks its Nodes, and drops it.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.createValidationRequestForNewNodes
func (r *Reconciler) createValidationRequestForNewNodes(ctx context.Context, key batchKey) (err error) {
	batch := r.batches[key]
	logger := klog.FromContext(ctx).WithValues(r.groupValues(key)...)

	ctx, span := otel.Tracer(tracerName).Start(ctx, BatchSpanName, trace.WithNewRoot(), trace.WithAttributes(
		attribute.String("newnode.rule", key.rule), attribute.Int("newnode.candidates", len(batch.nodes))))
	defer tracing.End(span, &err)

	ctx = tracing.WithSteps(ctx, Name, "")

	eligibleNames, err := r.getEligibleNodesInBatch(ctx, key)
	if err != nil {
		batchesEnded.WithLabelValues(resultFailure).Inc()

		return fmt.Errorf("failed to check the nodes of the batch: %w", err)
	}

	validationRequestName, targetedNodes, err := r.createValidationRequest(ctx, key, eligibleNames)
	if err != nil {
		batchesEnded.WithLabelValues(resultFailure).Inc()

		return fmt.Errorf("failed to create the ValidationRequest of the batch: %w", err)
	}

	if len(validationRequestName) == 0 {
		logger.Info("Ended a batch of new nodes with no eligible node, so it has no ValidationRequest", "candidates",
			slices.Sorted(maps.Keys(batch.nodes)))
		delete(r.batches, key)

		return nil
	}

	logger.Info("Created the ValidationRequest of a batch of new nodes", "validationRequest", validationRequestName,
		"nodes", targetedNodes)
	span.SetAttributes(attribute.String("k8s.object.name", validationRequestName),
		attribute.Int("newnode.nodes", len(targetedNodes)))

	for _, name := range targetedNodes {
		if err := r.setNewNodeValidationCondition(ctx, name, batch.nodes[name], validationRequestName); err != nil {
			batchesEnded.WithLabelValues(resultFailure).Inc()

			return fmt.Errorf("failed to mark the Node %s for the ValidationRequest %s: %w", name,
				validationRequestName, err)
		}
	}

	batchesEnded.WithLabelValues(resultSuccess).Inc()
	batchSize.Observe(float64(len(targetedNodes)))

	delete(r.batches, key)

	return nil
}

// getEligibleNodesInBatch returns the sorted members of the batch with their UID and rule in a live read, or an error.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.getEligibleNodesInBatch
func (r *Reconciler) getEligibleNodesInBatch(ctx context.Context, key batchKey) ([]string, error) {
	members := r.batches[key].nodes
	sorted := slices.Sorted(maps.Keys(members))

	var eligible []string

	for _, name := range sorted {
		logger := klog.FromContext(ctx).WithValues("node", name)

		var node corev1.Node
		if err := r.reader.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				logger.V(2).Info("The Node of a member of the batch is gone")

				continue
			}

			return nil, fmt.Errorf("failed to read the Node %s: %w", name, err)
		}

		if node.UID != members[name] {
			logger.V(2).Info("The Node of a member of the batch was created again")

			continue
		}

		rule, isEligible, err := r.isNodeEligibleForBatch(ctx, &node)
		if err != nil {
			return nil, fmt.Errorf("failed to check the Node %s: %w", name, err)
		}

		if !isEligible {
			continue
		}

		if rule.Name != key.rule {
			logger.V(2).Info("Left the Node out of the ValidationRequest of its batch: another NewNode rule "+
				"selects it", "newRule", rule.Name)

			continue
		}

		eligible = append(eligible, name)
	}

	return eligible, nil
}

// createValidationRequest creates the ValidationRequest of the batch of key, and returns its name and nodes, or none.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.createValidationRequest
func (r *Reconciler) createValidationRequest(ctx context.Context, key batchKey, eligibleNames []string) (string,
	[]string, error) {
	batch := r.batches[key]
	name := fmt.Sprintf("%s%d", requestPrefix, batch.endTime.UnixNano())

	if len(eligibleNames) == 0 {
		targets, err := r.getValidationRequestTargets(ctx, name)
		if apierrors.IsNotFound(err) {
			return "", nil, nil
		}

		if err != nil {
			return "", nil, fmt.Errorf("failed to find the nodes of the existing ValidationRequest: %w", err)
		}

		return name, targets, nil
	}

	validationRequest := &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{v1alpha1.NewNodeRuleAnnotation: key.rule}},
		Spec:       v1alpha1.ValidationRequestSpec{Trigger: v1alpha1.ValidationTriggerNewNode},
	}

	for _, test := range r.rules[key.rule].Tests {
		validationRequest.Spec.Tests = append(validationRequest.Spec.Tests, test.Name)
	}

	for _, nodeName := range eligibleNames {
		validationRequest.Spec.Targets = append(validationRequest.Spec.Targets,
			v1alpha1.ValidationTarget{Name: nodeName})
		validationRequest.OwnerReferences = append(validationRequest.OwnerReferences, metav1.OwnerReference{
			APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Node", Name: nodeName, UID: batch.nodes[nodeName]})
	}

	tracing.SetAnnotation(ctx, validationRequest)

	if err := r.client.Create(ctx, validationRequest, client.FieldOwner(Name)); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", nil, fmt.Errorf("failed to create the ValidationRequest %s for the new nodes %v: %w", name,
				eligibleNames, err)
		}

		targets, err := r.getValidationRequestTargets(ctx, name)
		if err != nil {
			return "", nil, fmt.Errorf("failed to find the nodes of the existing ValidationRequest for the new "+
				"nodes %v: %w", eligibleNames, err)
		}

		return name, targets, nil
	}

	return validationRequest.Name, eligibleNames, nil
}

// getValidationRequestTargets returns the names of the nodes of the ValidationRequest name, from the API server.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.getValidationRequestTargets
func (r *Reconciler) getValidationRequestTargets(ctx context.Context, name string) ([]string, error) {
	existing := &v1alpha1.ValidationRequest{}
	if err := r.reader.Get(ctx, client.ObjectKey{Name: name}, existing); err != nil {
		return nil, fmt.Errorf("failed to read the ValidationRequest %s: %w", name, err)
	}

	return existing.TargetNodeNames(), nil
}

// setNewNodeValidationCondition applies NewNodeValidated, Unknown with InProgress, to the Node with the member UID.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.setNewNodeValidationCondition
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: setNodeCondition
func (r *Reconciler) setNewNodeValidationCondition(ctx context.Context, nodeName string, memberUID types.UID,
	validationRequestName string) (err error) {
	ctx, span := tracing.Start(ctx, Name+".mark_node", tracing.NodeKey.String(nodeName))
	defer tracing.End(span, &err)

	logger := klog.FromContext(ctx).WithValues("node", nodeName, "validationRequest", validationRequestName)

	if memberUID == "" {
		logger.Info("The Node is not a member of the batch of the ValidationRequest, so it gets no condition")

		return nil
	}

	transition, err := r.lastTransitionTime(ctx, nodeName, memberUID)
	if err != nil {
		return fmt.Errorf("failed to find the last transition time of the condition: %w", err)
	}

	apply := corev1ac.Node(nodeName).WithUID(memberUID).WithStatus(corev1ac.NodeStatus().WithConditions(
		corev1ac.NodeCondition().
			WithType(v1alpha1.NodeConditionNewNodeValidated).
			WithStatus(corev1.ConditionUnknown).
			WithReason(v1alpha1.ReasonInProgress).
			WithMessage(conditionMessage(validationRequestName, "new node validation requested")).
			WithLastHeartbeatTime(metav1.Now()).
			WithLastTransitionTime(transition)))

	err = r.client.Status().Apply(ctx, apply, client.FieldOwner(Name), client.ForceOwnership)
	if err == nil {
		logger.V(2).Info("Applied the condition NewNodeValidated")

		return nil
	}

	if r.isReplaced(ctx, nodeName, memberUID) {
		return nil
	}

	return fmt.Errorf("failed to apply the condition %s to the Node %s: %w", v1alpha1.NodeConditionNewNodeValidated,
		nodeName, err)
}

// lastTransitionTime returns the time of the cached NewNodeValidated of the Node with the UID, when Unknown, or now.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: setNodeCondition
func (r *Reconciler) lastTransitionTime(ctx context.Context, nodeName string, memberUID types.UID) (metav1.Time,
	error) {
	var cached corev1.Node

	err := r.client.Get(ctx, client.ObjectKey{Name: nodeName}, &cached)
	if err != nil && !apierrors.IsNotFound(err) {
		return metav1.Time{}, fmt.Errorf("failed to read the Node %s: %w", nodeName, err)
	}

	if condition := newNodeCondition(&cached); condition != nil && cached.UID == memberUID &&
		condition.Status == corev1.ConditionUnknown {
		return condition.LastTransitionTime, nil
	}

	return metav1.Now(), nil
}

// conditionMessage returns the message of NewNodeValidated for the ValidationRequest name: its name first, then detail.
func conditionMessage(name, detail string) string {
	return fmt.Sprintf("%s%s: %s", conditionMessagePrefix, name, detail)
}

// isReplaced reports whether the API server has no Node with the name, or a Node with another UID than the member.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.setNewNodeValidationCondition
func (r *Reconciler) isReplaced(ctx context.Context, nodeName string, memberUID types.UID) bool {
	logger := klog.FromContext(ctx).WithValues("node", nodeName)

	var live corev1.Node

	err := r.reader.Get(ctx, client.ObjectKey{Name: nodeName}, &live)

	switch {
	case apierrors.IsNotFound(err):
		logger.Info("The Node is gone, so it gets no condition")

		return true
	case err == nil && live.UID != memberUID:
		logger.Info("The Node was created again after it joined the batch, so it gets no condition")

		return true
	default:
		return false
	}
}
