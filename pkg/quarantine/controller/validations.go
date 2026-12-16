package controller

// This file is the validation session of a node, which decides the release of a node that its quarantine handed off
// to a validation. In NVSentinel, the lifecycle-manager keeps the session in an annotation of the Node: each
// ValidationRequest of the node enters it when it starts, leaves it when it succeeds or is deleted, and stays in it as
// failed when it fails, until it is deleted or a later request with the same tests succeeds
// (releaseNodeFromSession and removeSessionEntry of validationrequest_nodes.go). The lifecycle-manager lifts the
// scheduling gate of the node when its session becomes empty. Here the ValidationRequests are the session: the
// quarantine stage reads the requests that target the node, and releases the node when none is unfinished or failed.

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// targetNodeField indexes the ValidationRequests by the names of the nodes that they target.
const targetNodeField = ".spec.targets.name"

// session is the validation session of a node: a ValidationRequest that keeps the node from its release.
type session struct {
	// unfinished is a request of the node that has not finished.
	unfinished string
	// failed is a request of the node that failed, and that no later request with the same tests superseded.
	failed string
}

// validationSession returns the validation session of node. It reads the ValidationRequests that target the node from
// the cache. own is the ValidationRequest of the revalidation of the Incident, which the cache can lag: a request that
// the cache does not have is read from the API server. The requests from before the Node was created are of an earlier
// Node with its name, so they are not in the session, as the annotations of a deleted Node go with it.
func (r *Reconciler) validationSession(ctx context.Context, node *v1.Node, own string) (session, error) {
	list := &v1alpha1.ValidationRequestList{}
	if err := r.validations.List(ctx, list, client.MatchingFields{targetNodeField: node.Name}); err != nil {
		return session{}, fmt.Errorf("failed to list the ValidationRequests of node %s: %w", node.Name, err)
	}

	requests := list.Items

	if own != "" && !slices.ContainsFunc(requests, func(vr v1alpha1.ValidationRequest) bool { return vr.Name == own }) {
		vr := &v1alpha1.ValidationRequest{}

		err := r.apiReader.Get(ctx, client.ObjectKey{Name: own}, vr)
		switch {
		case err == nil:
			if slices.Contains(targetNodeNames(vr), node.Name) {
				requests = append(requests, *vr)
			}
		case !apierrors.IsNotFound(err):
			return session{}, fmt.Errorf("failed to read ValidationRequest %s: %w", own, err)
		}
	}

	requests = slices.DeleteFunc(requests, func(vr v1alpha1.ValidationRequest) bool {
		return vr.DeletionTimestamp != nil || vr.CreationTimestamp.Before(&node.CreationTimestamp)
	})

	slices.SortFunc(requests, func(a, b v1alpha1.ValidationRequest) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name))
	})

	var s session

	for i := range requests {
		vr := &requests[i]

		switch vr.Status.Phase {
		case v1alpha1.ValidationPhaseSucceeded:
		case v1alpha1.ValidationPhaseFailed:
			if s.failed == "" && !superseded(vr, requests) {
				s.failed = vr.Name
			}
		default:
			if s.unfinished == "" {
				s.unfinished = vr.Name
			}
		}
	}

	return s, nil
}

// superseded reports whether a request of requests that succeeded after the failed request failed has the same tests
// (sameTests of the lifecycle-manager): the success removes the failed request from the session.
func superseded(failed *v1alpha1.ValidationRequest, requests []v1alpha1.ValidationRequest) bool {
	return slices.ContainsFunc(requests, func(vr v1alpha1.ValidationRequest) bool {
		return vr.Name != failed.Name && vr.Status.Phase == v1alpha1.ValidationPhaseSucceeded &&
			sameTests(vr.Spec.Tests, failed.Spec.Tests) && completedAfter(&vr, failed)
	})
}

// completedAfter reports whether a completed at the time of b or later. A request with no completion time completed at
// its creation.
func completedAfter(a, b *v1alpha1.ValidationRequest) bool {
	completion := func(vr *v1alpha1.ValidationRequest) int64 {
		if vr.Status.CompletionTime != nil {
			return vr.Status.CompletionTime.Unix()
		}

		return vr.CreationTimestamp.Unix()
	}

	return completion(a) >= completion(b)
}

// sameTests reports whether a and b name the same tests, in any order.
func sameTests(a, b []string) bool {
	sortedA := slices.Sorted(slices.Values(a))
	sortedB := slices.Sorted(slices.Values(b))

	return slices.Equal(sortedA, sortedB)
}

// targetNodeNames returns the nodes that the request targets by name.
func targetNodeNames(vr *v1alpha1.ValidationRequest) []string {
	var names []string

	for _, target := range vr.Spec.Targets {
		if target.Name != "" {
			names = append(names, target.Name)
		}
	}

	return names
}

// queueValidatedNodes queues the Incidents of the nodes that a ValidationRequest targets by name: a request that ends,
// or that someone deletes, can release them. The Incident of a node has the name of the node.
func queueValidatedNodes(_ context.Context, obj client.Object) []reconcile.Request {
	vr, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil
	}

	names := targetNodeNames(vr)
	requests := make([]reconcile.Request, 0, len(names))

	for _, name := range names {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
	}

	return requests
}
