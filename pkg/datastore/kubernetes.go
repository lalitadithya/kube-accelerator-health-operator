package datastore

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// The field managers of the sections of the status of the Incidents, one for each stage. A server-side apply removes
// the fields that its field manager applied before and now leaves out. Thus each stage applies its whole section.
const (
	quarantineFieldOwner   = "quarantine"
	drainFieldOwner        = "drainer"
	remediationFieldOwner  = "remediation"
	revalidationFieldOwner = "revalidation"
)

// kubernetesStore keeps the Incidents as Incident objects. It reads them from the informer cache of the manager, which
// the source of the store starts, and writes their status to the API server.
type kubernetesStore struct {
	cache  cache.Cache
	client client.Client
}

// NewKubernetesStore returns an IncidentStore that reads the Incident objects through c, the cache of the manager of
// the stage, and writes them with cl.
func NewKubernetesStore(c cache.Cache, cl client.Client) IncidentStore {
	return &kubernetesStore{cache: c, client: cl}
}

// Source watches the Incident objects: it sends a request for each Incident when the informer starts, and at each
// change.
func (s *kubernetesStore) Source() source.Source {
	return source.Kind(s.cache, &v1alpha1.Incident{}, &handler.TypedEnqueueRequestForObject[*v1alpha1.Incident]{})
}

// Get reads the Incident from the cache.
func (s *kubernetesStore) Get(ctx context.Context, name string) (*v1alpha1.Incident, error) {
	incident := &v1alpha1.Incident{}

	err := s.cache.Get(ctx, client.ObjectKey{Name: name}, incident)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	return incident, nil
}

// RecordQuarantine applies the quarantine section and the condition Quarantined to the status of the Incident, with
// server-side apply. The apply has no resourceVersion, so it does not conflict with a write of the spec or of another
// stage. The conditions are a list map by type, so the conditions of the other stages stay. The UID in the apply makes
// it fail on another object with the same name. applyStatus retries, because the Node already has the quarantine.
func (s *kubernetesStore) RecordQuarantine(
	ctx context.Context, incident *v1alpha1.Incident, quarantine *v1alpha1.QuarantineStatus,
	condition metav1.Condition,
) error {
	return s.applyStatus(ctx, incident, quarantineFieldOwner, &v1alpha1.IncidentStatus{
		Conditions: []metav1.Condition{condition},
		Quarantine: quarantine,
	})
}

// RecordDrain applies the drain section and the condition Drained, as RecordQuarantine does.
func (s *kubernetesStore) RecordDrain(
	ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus, condition metav1.Condition,
) error {
	return s.applyStatus(ctx, incident, drainFieldOwner, &v1alpha1.IncidentStatus{
		Conditions: []metav1.Condition{condition},
		Drain:      drain,
	})
}

// RecordRemediation applies the remediation section and the condition Remediated, as RecordQuarantine does.
func (s *kubernetesStore) RecordRemediation(
	ctx context.Context, incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
	condition metav1.Condition,
) error {
	return s.applyStatus(ctx, incident, remediationFieldOwner, &v1alpha1.IncidentStatus{
		Conditions:  []metav1.Condition{condition},
		Remediation: remediation,
	})
}

// RecordRevalidation applies the revalidation section and the condition Revalidated, as RecordQuarantine does. A
// condition with no type stays out of the apply. The apply then removes a condition that the stage applied before.
func (s *kubernetesStore) RecordRevalidation(
	ctx context.Context, incident *v1alpha1.Incident, revalidation *v1alpha1.RevalidationStatus,
	condition metav1.Condition,
) error {
	section := &v1alpha1.IncidentStatus{Revalidation: revalidation}
	if condition.Type != "" {
		section.Conditions = []metav1.Condition{condition}
	}

	return s.applyStatus(ctx, incident, revalidationFieldOwner, section)
}

// SetQuarantineFinalizer adds the finalizer of the quarantine stage to the Incident, or removes it, with a merge patch.
// A merge patch replaces the whole list of finalizers. Thus the patch has the resourceVersion of the Incident that Get
// returned, and fails with a conflict after a write of another writer. A removal from an Incident that is gone
// succeeds.
func (s *kubernetesStore) SetQuarantineFinalizer(ctx context.Context, incident *v1alpha1.Incident, present bool) error {
	updated := incident.DeepCopy()

	var changed bool
	if present {
		changed = controllerutil.AddFinalizer(updated, v1alpha1.QuarantineFinalizer)
	} else {
		changed = controllerutil.RemoveFinalizer(updated, v1alpha1.QuarantineFinalizer)
	}

	if !changed {
		return nil
	}

	err := s.client.Patch(ctx, updated, client.MergeFromWithOptions(incident, client.MergeFromWithOptimisticLock{}))
	if apierrors.IsNotFound(err) && !present {
		return nil
	}

	return err
}

// applyStatus applies the fields of status that one stage owns, with the field manager of the stage. It retries the
// errors that a retry can fix, as the Node patches do.
func (s *kubernetesStore) applyStatus(
	ctx context.Context, incident *v1alpha1.Incident, fieldOwner string, section *v1alpha1.IncidentStatus,
) error {
	status, err := runtime.DefaultUnstructuredConverter.ToUnstructured(section)
	if err != nil {
		return fmt.Errorf("failed to convert the status of Incident %s: %w", incident.Name, err)
	}

	apply := client.ApplyConfigurationFromUnstructured(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1alpha1.GroupVersion.String(),
		"kind":       "Incident",
		"metadata": map[string]any{
			"name": incident.Name,
			"uid":  string(incident.UID),
		},
		"status": status,
	}})

	retryable := func(err error) bool {
		return !apierrors.IsConflict(err) && kubeclient.IsRetryableNodePatchError(err)
	}

	err = retry.OnError(kubeclient.NodePatchBackoff(), retryable, func() error {
		return s.client.Status().Apply(ctx, apply, client.FieldOwner(fieldOwner), client.ForceOwnership)
	})
	if err != nil {
		return fmt.Errorf("failed to record the status of the %s stage in Incident %s: %w", fieldOwner, incident.Name,
			err)
	}

	return nil
}
