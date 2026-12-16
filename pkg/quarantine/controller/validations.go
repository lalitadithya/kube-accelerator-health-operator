package controller

// This file reads the validation session of a node, which decides the release of the node after its validation. In
// NVSentinel, the lifecycle-manager keeps the session in an annotation of the Node (validationrequest_nodes.go). Here
// the ValidationRequests that target the node are the session. A request leaves the session when it succeeds, or when
// someone deletes it. A failed request stays until a later request with the same tests succeeds.

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// session is the validation session of a node: the ValidationRequests that keep the node from its release.
type session struct {
	// unfinished is the oldest request of the node that has not finished.
	unfinished string
	// failed is the oldest request of the node that failed, and that no later request with the same tests superseded.
	failed string
}

// validationSession returns the validation session of node. own is the ValidationRequest of the revalidation of the
// Incident.
func (r *Reconciler) validationSession(ctx context.Context, node *v1.Node, own string) (session, error) {
	requests, err := r.sessionRequests(ctx, node, own)
	if err != nil {
		return session{}, err
	}

	var s session

	for i := range requests {
		s.add(&requests[i], requests)
	}

	return s, nil
}

// sessionRequests returns the ValidationRequests of the validation session of node, from the oldest to the newest. It
// reads the requests that target the node from the cache. The cache can lag for own, so it reads own from the API
// server when the cache does not have it. A request from before the creation of the Node is of an earlier Node with
// the name, so it is not in the session.
func (r *Reconciler) sessionRequests(ctx context.Context, node *v1.Node, own string) ([]v1alpha1.ValidationRequest,
	error) {
	list := &v1alpha1.ValidationRequestList{}

	err := r.validations.List(ctx, list, client.MatchingFields{stage.ValidationRequestNodeField: node.Name})
	if err != nil {
		return nil, fmt.Errorf("failed to list the ValidationRequests of node %s: %w", node.Name, err)
	}

	requests := list.Items

	if own != "" && !slices.ContainsFunc(requests, func(vr v1alpha1.ValidationRequest) bool { return vr.Name == own }) {
		vr := &v1alpha1.ValidationRequest{}

		err := r.apiReader.Get(ctx, client.ObjectKey{Name: own}, vr)
		switch {
		case err == nil:
			if slices.Contains(vr.TargetNodeNames(), node.Name) {
				requests = append(requests, *vr)
			}
		case !apierrors.IsNotFound(err):
			return nil, fmt.Errorf("failed to read ValidationRequest %s: %w", own, err)
		}
	}

	requests = slices.DeleteFunc(requests, func(vr v1alpha1.ValidationRequest) bool {
		return vr.DeletionTimestamp != nil || vr.CreationTimestamp.Before(&node.CreationTimestamp)
	})

	slices.SortFunc(requests, func(a, b v1alpha1.ValidationRequest) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name))
	})

	return requests, nil
}

// add enters the request vr in the session. requests are all the requests of the session, which superseded checks.
func (s *session) add(vr *v1alpha1.ValidationRequest, requests []v1alpha1.ValidationRequest) {
	switch vr.Status.Phase {
	case v1alpha1.ValidationPhaseSucceeded:
	case v1alpha1.ValidationPhaseFailed:
		if s.failed == "" && !superseded(vr, requests) {
			s.failed = vr.Name
		}
	case v1alpha1.ValidationPhasePending, v1alpha1.ValidationPhaseRunning:
		fallthrough
	default:
		// A request with no phase has not started yet, so it is unfinished too.
		if s.unfinished == "" {
			s.unfinished = vr.Name
		}
	}
}

// superseded reports whether another request of requests has the same tests as failed, and succeeded when failed
// ended or later. Such a success removes failed from the session.
func superseded(failed *v1alpha1.ValidationRequest, requests []v1alpha1.ValidationRequest) bool {
	return slices.ContainsFunc(requests, func(vr v1alpha1.ValidationRequest) bool {
		return vr.Name != failed.Name && vr.Status.Phase == v1alpha1.ValidationPhaseSucceeded &&
			sameTests(vr.Spec.Tests, failed.Spec.Tests) && completedAfter(&vr, failed)
	})
}

// completedAfter reports whether a completed at the time of b or later, in whole seconds. A request with no completion
// time completed at its creation.
func completedAfter(a, b *v1alpha1.ValidationRequest) bool {
	completion := func(vr *v1alpha1.ValidationRequest) int64 {
		if vr.Status.CompletionTime != nil {
			return vr.Status.CompletionTime.Unix()
		}

		return vr.CreationTimestamp.Unix()
	}

	return completion(a) >= completion(b)
}

// sameTests reports whether a and b name the same tests, in any order. It ports sameTests of the lifecycle-manager.
func sameTests(a, b []string) bool {
	sortedA := slices.Sorted(slices.Values(a))
	sortedB := slices.Sorted(slices.Values(b))

	return slices.Equal(sortedA, sortedB)
}

// queueValidatedNodes queues the Incidents of the nodes that a ValidationRequest targets by name: a request that ends,
// or that someone deletes, can release them. The Incident of a node has the name of the node.
func queueValidatedNodes(_ context.Context, obj client.Object) []reconcile.Request {
	vr, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil
	}

	names := vr.TargetNodeNames()
	requests := make([]reconcile.Request, 0, len(names))

	for _, name := range names {
		requests = append(requests, stage.IncidentRequest(name))
	}

	return requests
}
