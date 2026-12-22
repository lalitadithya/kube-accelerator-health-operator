package ttl

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// rule is a rule of the package that deletes an Incident. Its value is the reason of the delete, which decide logs.
type rule string

// The rules of the package.
const (
	// noRule is the decision to delete nothing.
	noRule rule = ""
	// nodeGone is rule 1: the Node of the nodeMeta of the Incident does not exist.
	nodeGone rule = "the Node does not exist"
	// nodeReplaced is rule 2: the Node of the nodeMeta has another UID: a new Node with the same name replaced it.
	nodeReplaced rule = "the Node has another UID: a new Node with the same name replaced it"
	// released is rule 3: the failures are resolved, and the quarantine stage lifted its quarantine.
	released rule = "the failures are resolved, and the quarantine stage lifted its quarantine"
	// expired is rule 4: the Incident has no activity for the TTL, and its response is not paused.
	expired rule = "the Incident has no activity for the TTL"
)

// rules are the rules of the package, in the order of the decision.
var rules = []rule{nodeGone, nodeReplaced, released, expired}

// decision is the decision of a pass: the rule that deletes the Incident, or noRule.
type decision struct {
	// rule is the rule that deletes the Incident, or noRule.
	rule rule

	// expiry is the time of rule 4: the last activity of the Incident plus the TTL.
	expiry time.Time

	// nodeUID is the UID of the Node, or "" when the Node does not exist.
	nodeUID types.UID
}

// decide is step 2: it returns the first rule that matches the Incident, and the time of rule 4.
// Kubernetes: pkg/controller/podgc/gc_controller.go: PodGCController.gcOrphaned
// Kubernetes: pkg/controller/podgc/gc_controller.go: PodGCController.discoverDeletedNodes
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	d := decision{expiry: lastActivity(incident).Add(r.ttl)}
	now := r.clock.Now()
	name := v1alpha1.NodeName(&incident.Spec)

	var err error
	if d.nodeUID, err = nodeUID(ctx, r.client, name, &corev1.Node{}); err != nil {
		return d, fmt.Errorf("failed to find the Node in the cache: %w", err)
	}

	if candidate := d.firstMatch(incident, now); candidate == nodeGone || candidate == nodeReplaced {
		if d.nodeUID, err = nodeUID(ctx, r.live, name, nodeMetadata()); err != nil {
			return d, fmt.Errorf("failed to confirm the Node with the API server: %w", err)
		}
	}

	if d.rule = d.firstMatch(incident, now); d.rule != noRule {
		klog.FromContext(ctx).V(2).Info("Decided to delete the Incident", "node", name, "why", string(d.rule))
	}

	return d, nil
}

// firstMatch returns the first rule that matches the Incident at now, or noRule.
func (d decision) firstMatch(incident *v1alpha1.Incident, now time.Time) rule {
	for _, candidate := range rules {
		if d.matches(candidate, incident, now) {
			return candidate
		}
	}

	return noRule
}

// matches reports whether the rule candidate matches the Incident at now, with the Node of the decision.
func (d decision) matches(candidate rule, incident *v1alpha1.Incident, now time.Time) bool {
	switch candidate {
	case nodeGone:
		return d.nodeUID == ""
	case nodeReplaced:
		return d.nodeUID != "" && incident.Spec.NodeMeta != nil && incident.Spec.NodeMeta.UID != d.nodeUID
	case released:
		return v1alpha1.IncidentResolved(&incident.Spec) &&
			stage.Reports(incident, v1alpha1.ConditionQuarantined, v1alpha1.ReasonUnquarantined)
	case expired:
		return !incident.Spec.ResponsePaused && !now.Before(d.expiry)
	case noRule:
	}

	return false
}

// lastActivity returns the newest lastTransitionTime of the conditions of the stages, or else the creation time.
func lastActivity(incident *v1alpha1.Incident) time.Time {
	last := incident.CreationTimestamp.Time

	for _, condition := range incident.Status.Conditions {
		if condition.LastTransitionTime.After(last) {
			last = condition.LastTransitionTime.Time
		}
	}

	return last
}

// nodeUID reads the Node with reader into node, and returns the UID of the Node, or "" when the Node does not exist.
// Kubernetes: pkg/controller/podgc/gc_controller.go: PodGCController.checkIfNodeExists
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.nodeUID
func nodeUID(ctx context.Context, reader client.Reader, name string, node client.Object) (types.UID, error) {
	err := reader.Get(ctx, client.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		return "", nil
	}

	if err != nil {
		return "", fmt.Errorf("failed to read the Node %s: %w", name, err)
	}

	return node.GetUID(), nil
}

// nodeMetadata returns an empty object for a read of the metadata of a Node from the API server.
func nodeMetadata() *metav1.PartialObjectMetadata {
	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	return node
}
