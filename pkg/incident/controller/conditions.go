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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// conditionsManager is the field manager of the conditions of the Nodes and of the finalizer of the Incidents.
const conditionsManager = "node-conditions"

// statusSubresource is the subresource of the conditions of a Node, in the managed fields of the Node.
const statusSubresource = "status"

// removalCheckDelay is the wait after a pass removes the conditions, before the next pass reads their owners again.
const removalCheckDelay = time.Second

// The reasons of the conditions, one for each status of the failures of a type.
const (
	// ReasonFailureOpen is the reason of the status True: an impact of the failure of the type is open.
	ReasonFailureOpen = "FailureOpen"
	// ReasonFailureResolved is the reason of the status False: the reporters resolved each impact of the type.
	ReasonFailureResolved = "FailureResolved"
)

// MaxMessageLength is the largest message of a condition, in bytes, as in the default limit of NVSentinel.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector.go: K8sConnectorConfig.MaxNodeConditionMessageLength
const MaxMessageLength = 1024

// The parts of a message.
const (
	// separator separates the impacts in a message.
	separator = "; "
	// cutSuffix ends an impact that the message limit cuts.
	cutSuffix = "..."
)

// conditionTypes are the types of failure of an Incident, in the order of the conditions of an apply.
var conditionTypes = []v1alpha1.IncidentType{
	v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded,
	v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded,
	v1alpha1.IncidentTypeNodeGroupFailed, v1alpha1.IncidentTypeNodeGroupDegraded,
}

// removeConditions is case 1: it removes the conditions, then the state label, from the Node, and then the finalizer.
func (r *Reconciler) removeConditions(ctx context.Context,
	incident *v1alpha1.Incident) (reconcile.Result, *unstructured.Unstructured, error) {
	name := v1alpha1.NodeName(&incident.Spec)

	conditions, label, err := r.liveOwners(ctx, name)
	if err != nil {
		return reconcile.Result{}, nil, fmt.Errorf("failed to check the writes on the live Node: %w", err)
	}

	if !conditions && !label && controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer) {
		reply, err := r.persistFinalizer(ctx, incident, false)

		return reconcile.Result{}, reply, err
	}

	if !conditions && !label {
		klog.FromContext(ctx).V(4).Info("Skipped the deleted Incident: the Node has no condition and no state label "+
			"of the controller, and the Incident has no finalizer of the controller", "node", name)

		return reconcile.Result{}, nil, nil
	}

	result, err := r.removeFromNode(ctx, name, conditions)

	return result, nil, err
}

// removeFromNode removes the conditions of the controller from the Node when it owns some, else its state label.
func (r *Reconciler) removeFromNode(ctx context.Context, name string, conditions bool) (reconcile.Result, error) {
	node, err := r.cachedNode(ctx, name)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to find the Node: %w", err)
	}

	switch {
	case node == nil:
		klog.FromContext(ctx).V(2).Info("Skipped the removal: the cache does not have the Node yet", "node", name)
	case conditions && len(ownConditions(node.Status.Conditions)) == 0:
		klog.FromContext(ctx).V(2).Info("Skipped the removal of the conditions: the cache does not show them yet",
			"node", name)
	case conditions:
		if err := r.applyConditions(ctx, name, nil); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to remove the conditions: %w", err)
		}

		return reconcile.Result{RequeueAfter: removalCheckDelay}, nil
	case node.Labels[v1alpha1.NodeStateLabel] == "":
		klog.FromContext(ctx).V(2).Info("Skipped the removal of the state label: the cache does not show it yet",
			"node", name)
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
func (r *Reconciler) syncConditions(ctx context.Context, incident *v1alpha1.Incident,
	node *corev1.Node) (reconcile.Result, *unstructured.Unstructured, bool, error) {
	logger := klog.FromContext(ctx).WithValues("node", node.Name)
	idle := reconcile.Result{RequeueAfter: r.ttlWait(incident)}

	wanted, err := r.wantsFinalizer(ctx, incident)
	if err != nil {
		return reconcile.Result{}, nil, false, fmt.Errorf("failed to check the finalizer: %w", err)
	}

	if wanted != controllerutil.ContainsFinalizer(incident, v1alpha1.NodeConditionsFinalizer) {
		reply, err := r.persistFinalizer(ctx, incident, wanted)

		return reconcile.Result{}, reply, false, err
	}

	if !wanted {
		logger.V(2).Info("Skipped the conditions and the state: the Incident has no failure and no state, and the " +
			"Node has no condition and no state label of the controller")

		return idle, nil, false, nil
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

// wantsFinalizer reports whether the Incident needs the finalizer: failures or a state, or writes on the live Node.
func (r *Reconciler) wantsFinalizer(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	state, err := nodeState(incident)
	if err != nil {
		return false, fmt.Errorf("failed to find the state of the node: %w", err)
	}

	if len(incident.Spec.Incidents) > 0 || state != "" {
		return true, nil
	}

	conditions, label, err := r.liveOwners(ctx, v1alpha1.NodeName(&incident.Spec))
	if err != nil {
		return false, fmt.Errorf("failed to check the writes on the live Node: %w", err)
	}

	return conditions || label, nil
}

// persistFinalizer adds or removes the finalizer of the Incident as conditionsManager, and returns the reply or nil.
func (r *Reconciler) persistFinalizer(ctx context.Context, incident *v1alpha1.Incident,
	finalizer bool) (*unstructured.Unstructured, error) {
	metadata := map[string]any{"name": incident.Name, "uid": string(incident.UID)}

	if finalizer {
		metadata["finalizers"] = []any{v1alpha1.NodeConditionsFinalizer}
	}

	gvk, err := apiutil.GVKForObject(incident, r.client.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of Incident %s: %w", incident.Name, err)
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata}}
	apply.SetGroupVersionKind(gvk)

	err = r.client.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(conditionsManager))

	switch {
	case finalizer && err != nil:
		return nil, fmt.Errorf("failed to add the finalizer to Incident %s: %w", incident.Name, err)
	case finalizer:
		klog.FromContext(ctx).V(2).Info("Added the finalizer before the first condition of the Node", "node",
			v1alpha1.NodeName(&incident.Spec))
	case apierrors.IsConflict(err) || apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("failed to remove the finalizer from Incident %s: %w", incident.Name, err)
	default:
		klog.FromContext(ctx).V(2).Info("Removed the finalizer: the Node has no condition of the Incident", "node",
			v1alpha1.NodeName(&incident.Spec))
	}

	return apply, nil
}

// applyConditions applies the conditions to the status of the Node, and removes each other condition of the manager.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.readAndUpdateNode
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: conditionsPatch
func (r *Reconciler) applyConditions(ctx context.Context, node string, conditions []corev1.NodeCondition) error {
	apply := corev1ac.Node(node)

	if len(conditions) > 0 {
		status := corev1ac.NodeStatus()

		for _, condition := range conditions {
			status.WithConditions(corev1ac.NodeCondition().
				WithType(condition.Type).
				WithStatus(condition.Status).
				WithReason(condition.Reason).
				WithMessage(condition.Message).
				WithLastHeartbeatTime(condition.LastHeartbeatTime).
				WithLastTransitionTime(condition.LastTransitionTime))
		}

		apply.WithStatus(status)
	}

	err := r.client.Status().Apply(ctx, apply, client.FieldOwner(conditionsManager), client.ForceOwnership)
	if apierrors.IsNotFound(err) {
		klog.FromContext(ctx).V(2).Info("Did not apply the conditions: the Node is gone", "node", node)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to apply the conditions to the Node %s: %w", node, err)
	}

	klog.FromContext(ctx).V(2).Info("Applied the conditions", "node", node, "conditions", len(conditions))

	return nil
}

// wantedConditions returns the condition of each failure with impacts in entries, with the times of onNode or now.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: buildConditionEventsMap
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.processNodeCondition
func wantedConditions(entries []v1alpha1.IncidentEntry, onNode []corev1.NodeCondition,
	now metav1.Time) []corev1.NodeCondition {
	var wanted []corev1.NodeCondition

	for _, conditionType := range conditionTypes {
		i := slices.IndexFunc(entries, func(entry v1alpha1.IncidentEntry) bool { return entry.Type == conditionType })
		if i < 0 || len(entries[i].Impact) == 0 {
			continue
		}

		status := corev1.ConditionFalse
		if v1alpha1.EntryOpen(&entries[i]) {
			status = corev1.ConditionTrue
		}

		condition := corev1.NodeCondition{
			Type:               corev1.NodeConditionType(conditionType),
			Status:             status,
			Reason:             reasonOf(status),
			Message:            message(&entries[i]),
			LastHeartbeatTime:  now,
			LastTransitionTime: now,
		}

		if old := findCondition(onNode, condition.Type); old != nil {
			if old.Status == condition.Status {
				condition.LastTransitionTime = old.LastTransitionTime
			}

			if sameCondition(*old, condition) {
				condition.LastHeartbeatTime = old.LastHeartbeatTime
			}
		}

		wanted = append(wanted, condition)
	}

	return wanted
}

// reasonOf returns the reason of a condition with the status of the failure of its type.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.updateHealthEventReason
func reasonOf(status corev1.ConditionStatus) string {
	if status == corev1.ConditionTrue {
		return ReasonFailureOpen
	}

	return ReasonFailureResolved
}

// message returns the message of the condition of entry from its open impacts, such as "gpu gpu-0: XID79", or Resolved.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.constructHealthEventMessage
func message(entry *v1alpha1.IncidentEntry) string {
	var parts []string

	for i := range entry.Impact {
		impact := &entry.Impact[i]

		entity, ok := v1alpha1.ImpactEntity(entry, impact)
		if impact.Resolved || !ok {
			continue
		}

		var b strings.Builder

		b.WriteString(entity.Kind)

		if entity.Match != "" {
			b.WriteString(" " + entity.Match)
		}

		b.WriteString(": " + impact.Reason)

		if len(impact.RecoveryLadder) > 0 && impact.RecoveryLadder[0].Action != "" {
			b.WriteString(" (recovery: " + impact.RecoveryLadder[0].Action + ")")
		}

		parts = append(parts, b.String())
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

		if next+len(more(len(parts)-kept-1)) > limit {
			break
		}

		kept, length = kept+1, next
	}

	if kept > 0 {
		return strings.Join(parts[:kept], separator) + more(len(parts)-kept)
	}

	suffix := cutSuffix + more(len(parts)-1)
	end := max(limit-len(suffix), 0)

	for end > 0 && !utf8.RuneStart(parts[0][end]) {
		end--
	}

	return parts[0][:end] + suffix
}

// more returns the end of a message that leaves out count parts, or "" for none.
func more(count int) string {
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
		if found := findCondition(current, condition.Type); found == nil || !sameCondition(*found, condition) {
			return false
		}
	}

	return true
}

// sameCondition reports whether a and b have the same type, status, reason and message.
func sameCondition(a, b corev1.NodeCondition) bool {
	return a.Type == b.Type && a.Status == b.Status && a.Reason == b.Reason && a.Message == b.Message
}

// findCondition returns the condition of the given type in conditions, or nil.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: findNodeCondition
func findCondition(conditions []corev1.NodeCondition, conditionType corev1.NodeConditionType) *corev1.NodeCondition {
	if i := slices.IndexFunc(conditions, func(c corev1.NodeCondition) bool { return c.Type == conditionType }); i >= 0 {
		return &conditions[i]
	}

	return nil
}

// ownConditions returns the conditions of conditions with a type of the controller: a type of failure of an Incident.
func ownConditions(conditions []corev1.NodeCondition) []corev1.NodeCondition {
	var own []corev1.NodeCondition

	for _, condition := range conditions {
		if slices.Contains(conditionTypes, v1alpha1.IncidentType(condition.Type)) {
			own = append(own, condition)
		}
	}

	return own
}

// liveOwners reports whether conditionsManager and stateManager own fields of the Node, from the API server.
func (r *Reconciler) liveOwners(ctx context.Context, name string) (conditions, label bool, err error) {
	live := nodeMetadata()

	err = r.live.Get(ctx, client.ObjectKey{Name: name}, live)
	if apierrors.IsNotFound(err) {
		return false, false, nil
	}

	if err != nil {
		return false, false, fmt.Errorf("failed to read the managed fields of the Node %s: %w", name, err)
	}

	return owns(live, conditionsManager, statusSubresource), owns(live, stateManager, ""), nil
}

// nodeMetadata returns an empty object for a read of the metadata of a Node from the API server.
func nodeMetadata() *metav1.PartialObjectMetadata {
	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	return node
}

// owns reports whether manager owns fields of node in the subresource, or in the main resource for "".
func owns(node metav1.Object, manager, subresource string) bool {
	return slices.ContainsFunc(node.GetManagedFields(), func(entry metav1.ManagedFieldsEntry) bool {
		return entry.Manager == manager && entry.Subresource == subresource
	})
}

// cachedNode returns the Node with the given name from the cache, or nil when the cache does not have it.
func (r *Reconciler) cachedNode(ctx context.Context, name string) (*corev1.Node, error) {
	node := &corev1.Node{}

	err := r.client.Get(ctx, client.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the Node %s from the cache: %w", name, err)
	}

	return node, nil
}
