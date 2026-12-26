package controller

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// conditionsManager is the field manager of the conditions of the Nodes and of the finalizer of the Incidents.
const conditionsManager = "node-conditions"

// statusSubresource is the subresource of the conditions of a Node, in the managed fields of the Node.
const statusSubresource = "status"

// removalCheckDelay is the wait after a pass removes the conditions, before the next pass reads their owners again.
const removalCheckDelay = time.Second

// The reasons of the conditions, one for each status of the entry of a type.
const (
	// ReasonFailureOpen is the reason of the status True: an impact of the entry of the type is open.
	ReasonFailureOpen = "FailureOpen"
	// ReasonFailureResolved is the reason of the status False: the agents resolved each impact of the type.
	ReasonFailureResolved = "FailureResolved"
)

// MaxMessageLength is the largest message of a condition, in bytes.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector.go: K8sConnectorConfig.MaxNodeConditionMessageLength
const MaxMessageLength = 1024

// The parts of a message.
const (
	// separator separates the impacts in a message.
	separator = "; "
	// cutSuffix ends an impact that the message limit cuts.
	cutSuffix = "..."
)

// conditionTypes are the entry types of an Incident, in the order of the conditions of an apply.
var conditionTypes = []incidentv1alpha1.IncidentType{
	incidentv1alpha1.IncidentTypeDeviceFailed,
	incidentv1alpha1.IncidentTypeDeviceDegraded,
	incidentv1alpha1.IncidentTypeNodeFailed,
	incidentv1alpha1.IncidentTypeNodeDegraded,
	incidentv1alpha1.IncidentTypeNodeGroupFailed,
	incidentv1alpha1.IncidentTypeNodeGroupDegraded,
}

// removeConditions is case 1: it removes the conditions, then the state label, from the Node, and then the finalizer.
func (r *Reconciler) removeConditions(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
) (reconcile.Result, *unstructured.Unstructured, error) {
	logger := klog.FromContext(ctx)
	nodeName := incidentv1alpha1.NodeName(&incident.Spec)

	ownsConditions, ownsLabel, err := r.liveOwners(ctx, nodeName)
	if err != nil {
		return reconcile.Result{}, nil, fmt.Errorf("failed to check the writes on the live Node: %w", err)
	}

	nothingOnNode := !ownsConditions && !ownsLabel
	hasFinalizer := controllerutil.ContainsFinalizer(incident, incidentv1alpha1.NodeConditionsFinalizer)

	if nothingOnNode && hasFinalizer {
		reply, err := r.persistFinalizer(ctx, incident, false)

		return reconcile.Result{}, reply, err
	}

	if nothingOnNode {
		logger.V(4).Info("Skipped the deleted Incident: the Node has no condition and no state label of the "+
			"controller, and the Incident has no finalizer of the controller",
			"node", nodeName)

		return reconcile.Result{}, nil, nil
	}

	result, err := r.removeFromNode(ctx, nodeName, ownsConditions)

	return result, nil, err
}

// removeFromNode removes the conditions of the controller from the Node when it owns some, else its state label.
func (r *Reconciler) removeFromNode(
	ctx context.Context,
	nodeName string,
	ownsConditions bool,
) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	node, err := r.cachedNode(ctx, nodeName)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to find the Node: %w", err)
	}

	switch {
	case node == nil:
		logger.V(2).Info("Skipped the removal: the cache does not have the Node yet",
			"node", nodeName)
	case ownsConditions && len(ownConditions(node.Status.Conditions)) == 0:
		logger.V(2).Info("Skipped the removal of the conditions: the cache does not show them yet",
			"node", nodeName)
	case ownsConditions:
		if err := r.applyConditions(ctx, nodeName, nil); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to remove the conditions: %w", err)
		}

		return reconcile.Result{RequeueAfter: removalCheckDelay}, nil
	case node.Labels[incidentv1alpha1.NodeStateLabel] == "":
		logger.V(2).Info("Skipped the removal of the state label: the cache does not show it yet",
			"node", nodeName)
	default:
		if err := r.applyState(ctx, node, ""); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to remove the state label: %w", err)
		}

		return reconcile.Result{RequeueAfter: removalCheckDelay}, nil
	}

	return reconcile.Result{}, nil
}

// syncConditions is case 5 on node: the finalizer with the reply of its write, or the conditions; true: in sync.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.updateNodeConditions
func (r *Reconciler) syncConditions(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	node *corev1.Node,
) (reconcile.Result, *unstructured.Unstructured, bool, error) {
	logger := klog.FromContext(ctx).WithValues("node", node.Name)
	idle := reconcile.Result{RequeueAfter: r.ttlWait(incident)}

	wanted, err := r.wantsFinalizer(ctx, incident)
	if err != nil {
		return reconcile.Result{}, nil, false, fmt.Errorf("failed to check the finalizer: %w", err)
	}

	if wanted != controllerutil.ContainsFinalizer(incident, incidentv1alpha1.NodeConditionsFinalizer) {
		reply, err := r.persistFinalizer(ctx, incident, wanted)

		return reconcile.Result{}, reply, false, err
	}

	if !wanted {
		logger.V(2).Info("Skipped the conditions and the state: the Incident has no impact, and the Node has no " +
			"condition and no state label of the controller")

		return idle, nil, false, nil
	}

	if !r.nodeConditions {
		return idle, nil, true, nil
	}

	current := ownConditions(node.Status.Conditions)
	conditions := wantedConditions(incident.Spec.Incidents, current, metav1.NewTime(r.clock.Now()))

	if sameConditions(current, conditions) {
		return idle, nil, true, nil
	}

	if err := r.applyConditions(ctx, node.Name, conditions); err != nil {
		return reconcile.Result{}, nil, false, fmt.Errorf("failed to apply the conditions: %w", err)
	}

	if len(conditions) == 0 {
		return reconcile.Result{RequeueAfter: removalCheckDelay}, nil, false, nil
	}

	return reconcile.Result{}, nil, false, nil
}

// wantsFinalizer reports whether the Incident needs the finalizer: an impact, or writes on the live Node.
func (r *Reconciler) wantsFinalizer(ctx context.Context, incident *incidentv1alpha1.Incident) (bool, error) {
	if hasImpact(&incident.Spec) {
		return true, nil
	}

	ownsConditions, ownsLabel, err := r.liveOwners(ctx, incidentv1alpha1.NodeName(&incident.Spec))
	if err != nil {
		return false, fmt.Errorf("failed to check the writes on the live Node: %w", err)
	}

	return ownsConditions || ownsLabel, nil
}

// hasImpact reports whether an entry of spec has an impact, open or resolved.
func hasImpact(spec *incidentv1alpha1.IncidentSpec) bool {
	for _, entry := range spec.Incidents {
		if len(entry.Impact) > 0 {
			return true
		}
	}

	return false
}

// persistFinalizer adds or removes the finalizer of the Incident as conditionsManager, and returns the reply or nil.
func (r *Reconciler) persistFinalizer(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	addFinalizer bool,
) (*unstructured.Unstructured, error) {
	logger := klog.FromContext(ctx)
	metadata := map[string]any{"name": incident.Name, "uid": string(incident.UID)}

	if addFinalizer {
		metadata["finalizers"] = []any{incidentv1alpha1.NodeConditionsFinalizer}
	}

	gvk, err := apiutil.GVKForObject(incident, r.client.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of Incident %s: %w", incident.Name, err)
	}

	finalizerApply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata}}
	finalizerApply.SetGroupVersionKind(gvk)

	applyConfiguration := client.ApplyConfigurationFromUnstructured(finalizerApply)
	err = r.client.Apply(ctx, applyConfiguration, client.FieldOwner(conditionsManager))

	switch {
	case addFinalizer && err != nil:
		return nil, fmt.Errorf("failed to add the finalizer to Incident %s: %w", incident.Name, err)
	case addFinalizer:
		logger.V(2).Info("Added the finalizer before the first condition of the Node",
			"node", incidentv1alpha1.NodeName(&incident.Spec))
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("failed to remove the finalizer from Incident %s: %w", incident.Name, err)
	default:
		logger.V(2).Info("Removed the finalizer: the Node has no condition of the Incident",
			"node", incidentv1alpha1.NodeName(&incident.Spec))
	}

	return finalizerApply, nil
}

// applyConditions applies the conditions to the status of the Node, and removes each other condition of the manager.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.readAndUpdateNode
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: conditionsPatch
func (r *Reconciler) applyConditions(ctx context.Context, nodeName string, conditions []corev1.NodeCondition) error {
	logger := klog.FromContext(ctx)
	nodeApply := corev1ac.Node(nodeName)

	if len(conditions) > 0 {
		status := corev1ac.NodeStatus()

		for _, condition := range conditions {
			conditionApply := corev1ac.NodeCondition().
				WithType(condition.Type).
				WithStatus(condition.Status).
				WithReason(condition.Reason).
				WithMessage(condition.Message).
				WithLastHeartbeatTime(condition.LastHeartbeatTime).
				WithLastTransitionTime(condition.LastTransitionTime)

			status.WithConditions(conditionApply)
		}

		nodeApply.WithStatus(status)
	}

	err := r.client.Status().Apply(ctx, nodeApply, client.FieldOwner(conditionsManager), client.ForceOwnership)
	if apierrors.IsNotFound(err) {
		logger.V(2).Info("Did not apply the conditions: the Node is gone",
			"node", nodeName)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to apply the conditions to the Node %s: %w", nodeName, err)
	}

	logger.V(2).Info("Applied the conditions",
		"node", nodeName,
		"conditions", len(conditions))

	return nil
}

// wantedConditions returns the condition of each entry with impacts in entries, with the times of onNode or now.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: buildConditionEventsMap
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.processNodeCondition
func wantedConditions(
	entries []incidentv1alpha1.IncidentEntry,
	onNode []corev1.NodeCondition,
	now metav1.Time,
) []corev1.NodeCondition {
	var wanted []corev1.NodeCondition

	for _, conditionType := range conditionTypes {
		entry := findEntry(entries, conditionType)
		if entry == nil || len(entry.Impact) == 0 {
			continue
		}

		status := corev1.ConditionFalse
		if incidentv1alpha1.EntryOpen(entry) {
			status = corev1.ConditionTrue
		}

		condition := corev1.NodeCondition{
			Type:               corev1.NodeConditionType(conditionType),
			Status:             status,
			Reason:             reasonOf(status),
			Message:            conditionMessage(entry),
			LastHeartbeatTime:  now,
			LastTransitionTime: now,
		}

		if existing := findCondition(onNode, condition.Type); existing != nil {
			if existing.Status == condition.Status {
				condition.LastTransitionTime = existing.LastTransitionTime
			}

			if sameCondition(*existing, condition) {
				condition.LastHeartbeatTime = existing.LastHeartbeatTime
			}
		}

		wanted = append(wanted, condition)
	}

	return wanted
}

// reasonOf returns the reason of a condition with the status of the entry of its type.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.updateHealthEventReason
func reasonOf(status corev1.ConditionStatus) string {
	if status == corev1.ConditionTrue {
		return ReasonFailureOpen
	}

	return ReasonFailureResolved
}

// conditionMessage returns the condition message of entry: its open impacts, such as "gpu gpu-0: XID79", or Resolved.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.constructHealthEventMessage
func conditionMessage(entry *incidentv1alpha1.IncidentEntry) string {
	var parts []string

	for i := range entry.Impact {
		impact := &entry.Impact[i]

		entity, ok := incidentv1alpha1.ImpactEntity(entry, impact)
		if impact.Resolved || !ok {
			continue
		}

		var part strings.Builder

		part.WriteString(entity.Kind)

		if entity.Match != "" {
			part.WriteString(" " + entity.Match)
		}

		part.WriteString(": " + impact.Reason)

		if len(impact.RecoveryLadder) > 0 && impact.RecoveryLadder[0].Action != "" {
			part.WriteString(" (recovery: " + impact.RecoveryLadder[0].Action + ")")
		}

		parts = append(parts, part.String())
	}

	if len(parts) == 0 {
		return "Resolved"
	}

	return fit(parts, MaxMessageLength)
}

// fit joins parts with separator into at most limit bytes: the first parts whole, and then the count of the others.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.truncateNodeConditionMessage
func fit(parts []string, limit int) string {
	if joined := strings.Join(parts, separator); len(joined) <= limit {
		return joined
	}

	kept, length := 0, 0

	for kept < len(parts) {
		next := length + len(parts[kept])
		if kept > 0 {
			next += len(separator)
		}

		if next+len(moreSuffix(len(parts)-kept-1)) > limit {
			break
		}

		kept, length = kept+1, next
	}

	if kept > 0 {
		return strings.Join(parts[:kept], separator) + moreSuffix(len(parts)-kept)
	}

	suffix := cutSuffix + moreSuffix(len(parts)-1)
	end := max(limit-len(suffix), 0)

	for end > 0 && !utf8.RuneStart(parts[0][end]) {
		end--
	}

	return parts[0][:end] + suffix
}

// moreSuffix returns the end of a message that leaves out count parts, or "" for none.
func moreSuffix(count int) string {
	if count == 0 {
		return ""
	}

	return separator + strconv.Itoa(count) + " more in the Incident"
}

// sameConditions reports whether current and wanted have the same conditions, in any order and with any times.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.processNodeCondition
func sameConditions(current, wanted []corev1.NodeCondition) bool {
	if len(current) != len(wanted) {
		return false
	}

	for _, condition := range wanted {
		found := findCondition(current, condition.Type)
		if found == nil || !sameCondition(*found, condition) {
			return false
		}
	}

	return true
}

// sameCondition reports whether condition and otherCondition have the same type, status, reason and message.
func sameCondition(condition, otherCondition corev1.NodeCondition) bool {
	return condition.Type == otherCondition.Type &&
		condition.Status == otherCondition.Status &&
		condition.Reason == otherCondition.Reason &&
		condition.Message == otherCondition.Message
}

// findCondition returns the condition of the given type in conditions, or nil.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: findNodeCondition
func findCondition(conditions []corev1.NodeCondition, conditionType corev1.NodeConditionType) *corev1.NodeCondition {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return &conditions[i]
		}
	}

	return nil
}

// ownConditions returns the conditions of conditions with a type of the controller: an entry type of an Incident.
func ownConditions(conditions []corev1.NodeCondition) []corev1.NodeCondition {
	var own []corev1.NodeCondition

	for _, condition := range conditions {
		if slices.Contains(conditionTypes, incidentv1alpha1.IncidentType(condition.Type)) {
			own = append(own, condition)
		}
	}

	return own
}

// liveOwners reports whether the managers of the turned-on Node writes own fields of the Node, from the API server.
func (r *Reconciler) liveOwners(ctx context.Context, nodeName string) (ownsConditions, ownsLabel bool, err error) {
	if !r.nodeConditions && !r.nodeStateLabel {
		return false, false, nil
	}

	liveNode := nodeMetadata()

	err = r.apiReader.Get(ctx, client.ObjectKey{Name: nodeName}, liveNode)
	if apierrors.IsNotFound(err) {
		return false, false, nil
	}

	if err != nil {
		return false, false, fmt.Errorf("failed to read the managed fields of the Node %s: %w", nodeName, err)
	}

	ownsConditions = r.nodeConditions && owns(liveNode, conditionsManager, statusSubresource)
	ownsLabel = r.nodeStateLabel && owns(liveNode, stateManager, "")

	return ownsConditions, ownsLabel, nil
}

// nodeMetadata returns an empty object for a read of the metadata of a Node from the API server.
func nodeMetadata() *metav1.PartialObjectMetadata {
	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	return node
}

// owns reports whether manager owns fields of node in the subresource, or in the main resource for "".
func owns(node metav1.Object, manager, subresource string) bool {
	for _, managed := range node.GetManagedFields() {
		if managed.Manager == manager && managed.Subresource == subresource {
			return true
		}
	}

	return false
}

// cachedNode returns the Node with the given name from the cache, or nil when the cache does not have it.
func (r *Reconciler) cachedNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	node := &corev1.Node{}

	err := r.client.Get(ctx, client.ObjectKey{Name: nodeName}, node)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the Node %s from the cache: %w", nodeName, err)
	}

	return node, nil
}
