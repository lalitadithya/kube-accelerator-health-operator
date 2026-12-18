package datastore

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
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
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore
type kubernetesStore struct {
	cache  cache.Cache
	client client.Client

	// written holds, by Incident name, the Incident that the last write of the store returned. Get returns it while
	// the cache holds an older version of the same Incident.
	//
	// Known limit: an entry stays until Get finds the write or a later version in the cache, or finds no Incident.
	// Each change of an Incident queues a pass of the stage, so the next Get comes soon after the cache has the write.
	written sync.Map
}

// NewKubernetesStore returns an IncidentStore that reads the Incident objects through c, the cache of the manager of
// the stage, and writes them with cl.
func NewKubernetesStore(c cache.Cache, cl client.Client) IncidentStore {
	return &kubernetesStore{cache: c, client: cl}
}

// Source watches the Incident objects: it sends a request for each Incident when the informer starts, and at each
// change.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.Watch
func (s *kubernetesStore) Source() source.Source {
	return source.Kind(s.cache, &v1alpha1.Incident{}, &handler.TypedEnqueueRequestForObject[*v1alpha1.Incident]{})
}

// Get reads the Incident from the cache. While the cache holds an older version of the Incident that the store wrote
// last, Get returns the reply of that write. So a pass never decides on a state older than the last write of its
// stage. The write of another controller can queue the pass before the cache has the write of the stage.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.View
func (s *kubernetesStore) Get(ctx context.Context, name string) (*v1alpha1.Incident, error) {
	entry, kept := s.written.Load(name)
	incident := &v1alpha1.Incident{}

	err := s.cache.Get(ctx, client.ObjectKey{Name: name}, incident)
	if apierrors.IsNotFound(err) {
		s.written.Delete(name)

		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	if kept {
		if reply := entry.(*v1alpha1.Incident); reply.UID == incident.UID &&
			newer(reply.ResourceVersion, incident.ResourceVersion) {
			return reply.DeepCopy(), nil
		}

		s.written.CompareAndDelete(name, entry)
	}

	return incident, nil
}

// newer reports whether resourceVersion a is newer than resourceVersion b. It returns false when a version is not a
// well-formed number, so Get then reads the cache.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: newer
func newer(a, b string) bool {
	c, err := resourceversion.CompareResourceVersion(a, b)

	return err == nil && c > 0
}

// remember keeps reply, the Incident that a write of the store returned, for Get.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.writeSection
func (s *kubernetesStore) remember(reply *unstructured.Unstructured) error {
	incident := &v1alpha1.Incident{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(reply.Object, incident); err != nil {
		return fmt.Errorf("failed to read the reply of the write of Incident %s: %w", reply.GetName(), err)
	}

	incident.SetManagedFields(nil)
	s.written.Store(incident.Name, incident)

	return nil
}

// RecordQuarantine applies the quarantine section and the condition Quarantined to the status of the Incident, with
// server-side apply. The apply has no resourceVersion, so it does not conflict with a write of the spec or of another
// stage. The conditions are a list map by type, so the conditions of the other stages stay. The UID in the apply makes
// it fail on another object with the same name.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordQuarantine
func (s *kubernetesStore) RecordQuarantine(
	ctx context.Context, incident *v1alpha1.Incident, quarantine *v1alpha1.QuarantineStatus,
	condition metav1.Condition,
) error {
	return s.applyStatus(ctx, incident, quarantineFieldOwner, &v1alpha1.IncidentStatus{Quarantine: quarantine},
		condition)
}

// RecordDrain applies the drain section and the condition Drained, as RecordQuarantine does.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordDrain
func (s *kubernetesStore) RecordDrain(
	ctx context.Context, incident *v1alpha1.Incident, drain *v1alpha1.DrainStatus, condition metav1.Condition,
) error {
	return s.applyStatus(ctx, incident, drainFieldOwner, &v1alpha1.IncidentStatus{Drain: drain}, condition)
}

// RecordRemediation applies the remediation section and the condition Remediated, as RecordQuarantine does.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.RecordRemediation
func (s *kubernetesStore) RecordRemediation(
	ctx context.Context, incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
	condition metav1.Condition,
) error {
	return s.applyStatus(ctx, incident, remediationFieldOwner, &v1alpha1.IncidentStatus{Remediation: remediation},
		condition)
}

// RecordRevalidation applies the revalidation section and the condition Revalidated, as RecordQuarantine does.
func (s *kubernetesStore) RecordRevalidation(
	ctx context.Context, incident *v1alpha1.Incident, revalidation *v1alpha1.RevalidationStatus,
	condition metav1.Condition,
) error {
	return s.applyStatus(ctx, incident, revalidationFieldOwner, &v1alpha1.IncidentStatus{Revalidation: revalidation},
		condition)
}

// SetQuarantineFinalizer adds the finalizer of the quarantine stage to the Incident, or removes it, with a server-side
// apply of the field manager of the stage. The finalizers are a set: the apply adds or removes only the finalizer of
// the stage, and keeps the finalizers of the other writers. Thus it does not conflict with another write. The apply
// has the UID of the Incident, so it never creates an Incident. A removal from an Incident that is gone succeeds. A
// finalizer of the stage that another field manager owns needs a merge patch (see removeFinalizerOfAnotherManager).
func (s *kubernetesStore) SetQuarantineFinalizer(ctx context.Context, incident *v1alpha1.Incident, present bool) error {
	apply, err := s.finalizerApply(incident, present)
	if err != nil {
		return err
	}

	err = s.client.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(quarantineFieldOwner))
	if err != nil && !present && apierrors.IsConflict(err) {
		// The API server refuses an apply with the UID of an Incident that is gone with a conflict.
		if gone, getErr := s.gone(ctx, incident); gone && getErr == nil {
			return nil
		}
	}

	if err != nil {
		return err
	}

	if !present && slices.Contains(apply.GetFinalizers(), v1alpha1.QuarantineFinalizer) {
		return s.removeFinalizerOfAnotherManager(ctx, apply)
	}

	// The client writes the reply of the API server into apply.
	return s.remember(apply)
}

// finalizerApply returns the apply of the finalizer of the stage to the Incident: its name, its UID, and the finalizer
// when present is set. The scheme of the client gives the group of the Incidents: the group of the CRD, or of the
// apiserver.
func (s *kubernetesStore) finalizerApply(incident *v1alpha1.Incident, present bool) (*unstructured.Unstructured,
	error) {
	metadata := map[string]any{"name": incident.Name, "uid": string(incident.UID)}
	if present {
		metadata["finalizers"] = []any{v1alpha1.QuarantineFinalizer}
	}

	gvk, err := apiutil.GVKForObject(incident, s.client.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of Incident %s: %w", incident.Name, err)
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata}}
	apply.SetGroupVersionKind(gvk)

	return apply, nil
}

// removeFinalizerOfAnotherManager removes the finalizer of the stage from applied, the Incident that the apply
// returned, with a merge patch. It is an exception to the server-side apply. Another field manager owns the finalizer,
// such as the merge patch of an earlier version of the stage. An apply removes only the fields of its own field
// manager. The patch has the resourceVersion of applied, so it fails with a conflict after another write.
func (s *kubernetesStore) removeFinalizerOfAnotherManager(ctx context.Context,
	applied *unstructured.Unstructured) error {
	finalizers := slices.DeleteFunc(slices.Clone(applied.GetFinalizers()), func(finalizer string) bool {
		return finalizer == v1alpha1.QuarantineFinalizer
	})

	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"finalizers": finalizers, "resourceVersion": applied.GetResourceVersion(),
	}})
	if err != nil {
		return fmt.Errorf("failed to build the finalizer patch of Incident %s: %w", applied.GetName(), err)
	}

	patched := &unstructured.Unstructured{}
	patched.SetGroupVersionKind(applied.GroupVersionKind())
	patched.SetName(applied.GetName())

	err = s.client.Patch(ctx, patched, client.RawPatch(types.MergePatchType, patch),
		client.FieldOwner(quarantineFieldOwner))
	if err != nil {
		return err
	}

	return s.remember(patched)
}

// gone reports whether the Incident is gone, or the API server has another Incident with its name.
func (s *kubernetesStore) gone(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	current := &v1alpha1.Incident{}

	err := s.client.Get(ctx, client.ObjectKeyFromObject(incident), current)
	if apierrors.IsNotFound(err) {
		return true, nil
	}

	if err != nil {
		return false, err
	}

	return current.UID != incident.UID, nil
}

// applyStatus applies section and condition, the fields of the status that one stage owns, with the field manager of
// the stage, and logs the record. A condition with no type stays out of the apply: the apply then removes a condition
// that the stage applied before. It does not retry: the controller of the stage runs the pass again after an error.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.writeSection
func (s *kubernetesStore) applyStatus(
	ctx context.Context, incident *v1alpha1.Incident, fieldOwner string, section *v1alpha1.IncidentStatus,
	condition metav1.Condition,
) error {
	if condition.Type != "" {
		section.Conditions = []metav1.Condition{condition}
	}

	reply, err := kubeclient.ApplyStatus(ctx, s.client, incident, section, fieldOwner, false)
	if err != nil {
		return fmt.Errorf("failed to record the status of the %s stage in Incident %s: %w", fieldOwner, incident.Name,
			err)
	}

	if err := s.remember(reply); err != nil {
		return err
	}

	keysAndValues := []any{"node", incident.Name, "stage", fieldOwner}
	for _, condition := range section.Conditions {
		keysAndValues = append(keysAndValues, "condition", condition.Type, "status", condition.Status,
			"reason", condition.Reason, "message", condition.Message)
	}

	klog.FromContext(ctx).V(2).Info("Recorded the stage", keysAndValues...)

	return nil
}
