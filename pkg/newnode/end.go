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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// validationRequestPrefix starts the name of the ValidationRequest of a batch, before its end time in nanoseconds.
const validationRequestPrefix = "newnode-"

// conditionMessagePrefix starts the message of NewNodeValidated, before the name of the ValidationRequest.
const conditionMessagePrefix = "Request "

// requestedDetail ends the message of NewNodeValidated while the ValidationRequest of the Node runs.
const requestedDetail = "new node validation requested"

// BatchSpanName is the name of the span of the end of a batch: the root of the trace of its ValidationRequest.
const BatchSpanName = Name + ".batch"

// tracerName is the name of the tracer of the ends of the batches.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode"

// flushExpiredBatches ends each batch whose end time is past, and freezes a batch whose end fails until its retry.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.flushExpiredBatches
func (r *Reconciler) flushExpiredBatches(ctx context.Context) {
	logger := klog.FromContext(ctx)
	now := time.Now()

	keys := slices.SortedFunc(maps.Keys(r.batches), func(left, right batchKey) int {
		return r.batches[left].endTime.Compare(r.batches[right].endTime)
	})

	for _, key := range keys {
		batch := r.batches[key]

		notDue := !now.After(batch.endTime) || now.Before(batch.retryAt)
		if notDue {
			continue
		}

		if err := r.createValidationRequestForNewNodes(ctx, key); err != nil {
			batch.retryAt = time.Now().Add(newNodeBatchRetryDelay)

			logger.Error(err, "Failed to end a batch of new nodes: the batch keeps its nodes until the next try",
				append(r.groupValues(key), "retryDelay", newNodeBatchRetryDelay)...)
		}
	}
}

// createValidationRequestForNewNodes creates the ValidationRequest of the batch of key, marks its Nodes, and drops it.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.createValidationRequestForNewNodes
func (r *Reconciler) createValidationRequestForNewNodes(ctx context.Context, key batchKey) (err error) {
	batch := r.batches[key]
	logger := klog.FromContext(ctx).WithValues(r.groupValues(key)...)

	attributes := trace.WithAttributes(
		attribute.String("newnode.rule", key.rule),
		attribute.Int("newnode.candidates", len(batch.nodes)),
	)

	ctx, span := otel.Tracer(tracerName).Start(ctx, BatchSpanName, trace.WithNewRoot(), attributes)
	defer tracing.End(span, &err)

	ctx = tracing.WithSteps(ctx, Name, "")

	eligibleNodeNames, err := r.getEligibleNodesInBatch(ctx, key)
	if err != nil {
		batchesEnded.WithLabelValues(resultFailure).Inc()

		return fmt.Errorf("failed to check the nodes of the batch: %w", err)
	}

	validationRequestName, targetNodeNames, err := r.createValidationRequest(ctx, key, eligibleNodeNames)
	if err != nil {
		batchesEnded.WithLabelValues(resultFailure).Inc()

		return fmt.Errorf("failed to create the ValidationRequest of the batch: %w", err)
	}

	if len(validationRequestName) == 0 {
		logger.Info("Ended a batch of new nodes with no eligible node, so it has no ValidationRequest",
			"candidates", batch.nodes)
		delete(r.batches, key)

		return nil
	}

	logger.Info("Created the ValidationRequest of a batch of new nodes",
		"validationRequest", validationRequestName,
		"nodes", targetNodeNames)
	span.SetAttributes(
		attribute.String("k8s.object.name", validationRequestName),
		attribute.Int("newnode.nodes", len(targetNodeNames)),
	)

	for _, nodeName := range targetNodeNames {
		err = r.setNewNodeValidationCondition(ctx, nodeName, batch.nodes[nodeName], validationRequestName)
		if err != nil {
			batchesEnded.WithLabelValues(resultFailure).Inc()

			return fmt.Errorf(
				"failed to mark the Node %s for the ValidationRequest %s: %w",
				nodeName,
				validationRequestName,
				err,
			)
		}
	}

	batchesEnded.WithLabelValues(resultSuccess).Inc()
	batchSize.Observe(float64(len(targetNodeNames)))

	delete(r.batches, key)

	return nil
}

// getEligibleNodesInBatch returns the sorted members of the batch with their UID and rule in a live read, or an error.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.getEligibleNodesInBatch
func (r *Reconciler) getEligibleNodesInBatch(ctx context.Context, key batchKey) ([]string, error) {
	members := r.batches[key].nodes
	sortedNodeNames := slices.Sorted(maps.Keys(members))

	var eligibleNodeNames []string

	for _, nodeName := range sortedNodeNames {
		logger := klog.FromContext(ctx).WithValues("node", nodeName)

		var node corev1.Node
		if err := r.apiReader.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				logger.V(2).Info("The Node of a member of the batch is gone")

				continue
			}

			return nil, fmt.Errorf("failed to read the Node %s: %w", nodeName, err)
		}

		if node.UID != members[nodeName] {
			logger.V(2).Info("The Node of a member of the batch was created again")

			continue
		}

		rule, isEligible, err := r.isNodeEligibleForBatch(ctx, &node)
		if err != nil {
			return nil, fmt.Errorf("failed to check the Node %s: %w", nodeName, err)
		}

		if !isEligible {
			continue
		}

		if rule.Name != key.rule {
			logger.V(2).Info("Left the Node out of the ValidationRequest of its batch: another NewNode rule selects it",
				"newRule", rule.Name)

			continue
		}

		eligibleNodeNames = append(eligibleNodeNames, nodeName)
	}

	return eligibleNodeNames, nil
}

// createValidationRequest creates the ValidationRequest of the batch of key, and returns its name and nodes, or none.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.createValidationRequest
func (r *Reconciler) createValidationRequest(
	ctx context.Context,
	key batchKey,
	eligibleNodeNames []string,
) (string, []string, error) {
	batch := r.batches[key]
	name := fmt.Sprintf("%s%d", validationRequestPrefix, batch.endTime.UnixNano())

	if len(eligibleNodeNames) == 0 {
		targets, err := r.getValidationRequestTargets(ctx, name)
		if apierrors.IsNotFound(err) {
			return "", nil, nil
		}

		if err != nil {
			return "", nil, fmt.Errorf("failed to find the nodes of the existing ValidationRequest: %w", err)
		}

		return name, targets, nil
	}

	validationRequest := &incidentv1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Annotations: map[string]string{incidentv1alpha1.NewNodeRuleAnnotation: key.rule},
		},
		Spec: incidentv1alpha1.ValidationRequestSpec{Trigger: incidentv1alpha1.ValidationTriggerNewNode},
	}

	for _, test := range r.rules[key.rule].Tests {
		validationRequest.Spec.Tests = append(validationRequest.Spec.Tests, test.Name)
	}

	for _, nodeName := range eligibleNodeNames {
		target := incidentv1alpha1.ValidationTarget{Name: nodeName}
		owner := metav1.OwnerReference{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "Node",
			Name:       nodeName,
			UID:        batch.nodes[nodeName],
		}

		validationRequest.Spec.Targets = append(validationRequest.Spec.Targets, target)
		validationRequest.OwnerReferences = append(validationRequest.OwnerReferences, owner)
	}

	tracing.SetAnnotation(ctx, validationRequest)

	if err := r.client.Create(ctx, validationRequest, client.FieldOwner(Name)); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", nil, fmt.Errorf(
				"failed to create the ValidationRequest %s for the new nodes %v: %w",
				name,
				eligibleNodeNames,
				err,
			)
		}

		targets, err := r.getValidationRequestTargets(ctx, name)
		if err != nil {
			return "", nil, fmt.Errorf("failed to find the nodes of the existing ValidationRequest: %w", err)
		}

		return name, targets, nil
	}

	return validationRequest.Name, eligibleNodeNames, nil
}

// getValidationRequestTargets returns the names of the nodes of the ValidationRequest name, from the API server.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.getValidationRequestTargets
func (r *Reconciler) getValidationRequestTargets(ctx context.Context, name string) ([]string, error) {
	existing := &incidentv1alpha1.ValidationRequest{}
	if err := r.apiReader.Get(ctx, client.ObjectKey{Name: name}, existing); err != nil {
		return nil, fmt.Errorf("failed to read the ValidationRequest %s: %w", name, err)
	}

	return existing.TargetNodeNames(), nil
}

// setNewNodeValidationCondition applies NewNodeValidated, Unknown with InProgress, to the Node with the member UID.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.setNewNodeValidationCondition
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: setNodeCondition
func (r *Reconciler) setNewNodeValidationCondition(
	ctx context.Context,
	nodeName string,
	memberUID types.UID,
	validationRequestName string,
) (err error) {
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

	appliedCondition := corev1ac.NodeCondition().
		WithType(incidentv1alpha1.NodeConditionNewNodeValidated).
		WithStatus(corev1.ConditionUnknown).
		WithReason(incidentv1alpha1.ReasonInProgress).
		WithMessage(conditionMessage(validationRequestName, requestedDetail)).
		WithLastHeartbeatTime(metav1.Now()).
		WithLastTransitionTime(transition)

	nodeApply := corev1ac.Node(nodeName).
		WithUID(memberUID).
		WithStatus(corev1ac.NodeStatus().WithConditions(appliedCondition))

	err = r.client.Status().Apply(ctx, nodeApply, client.FieldOwner(Name), client.ForceOwnership)
	if err == nil {
		logger.V(2).Info("Applied the condition NewNodeValidated")

		return nil
	}

	if r.isReplaced(ctx, nodeName, memberUID) {
		return nil
	}

	return fmt.Errorf(
		"failed to apply the condition %s to the Node %s: %w",
		incidentv1alpha1.NodeConditionNewNodeValidated,
		nodeName,
		err,
	)
}

// lastTransitionTime returns the time of the cached NewNodeValidated of the Node with the UID, when Unknown, or now.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: setNodeCondition
func (r *Reconciler) lastTransitionTime(
	ctx context.Context,
	nodeName string,
	memberUID types.UID,
) (metav1.Time, error) {
	var cached corev1.Node

	err := r.client.Get(ctx, client.ObjectKey{Name: nodeName}, &cached)
	if err != nil && !apierrors.IsNotFound(err) {
		return metav1.Time{}, fmt.Errorf("failed to read the Node %s: %w", nodeName, err)
	}

	condition := newNodeCondition(&cached)
	sameNode := cached.UID == memberUID
	conditionUnknown := condition != nil && condition.Status == corev1.ConditionUnknown

	if sameNode && conditionUnknown {
		return condition.LastTransitionTime, nil
	}

	return metav1.Now(), nil
}

// conditionMessage returns the message of NewNodeValidated for the ValidationRequest name: its name first, then detail.
func conditionMessage(validationRequestName, detail string) string {
	return fmt.Sprintf("%s%s: %s", conditionMessagePrefix, validationRequestName, detail)
}

// isReplaced reports whether the API server has no Node with the name, or a Node with another UID than the member.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.setNewNodeValidationCondition
func (r *Reconciler) isReplaced(ctx context.Context, nodeName string, memberUID types.UID) bool {
	logger := klog.FromContext(ctx).WithValues("node", nodeName)

	var live corev1.Node

	err := r.apiReader.Get(ctx, client.ObjectKey{Name: nodeName}, &live)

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
