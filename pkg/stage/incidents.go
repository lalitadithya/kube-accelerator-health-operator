package stage

// This file holds the code of the Incidents that the four stages share: the part of an Incident that each cache keeps,
// the record of a stage, and the replies of the last writes of a stage.

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// CachedIncident returns the part of incident that the cache of each controller of the Incidents keeps: the name, the
// UID, the resourceVersion, the generation, the deletion time, the annotation of the trace context, and all the
// conditions. The stages coordinate through the conditions, so each cache keeps all of them. A pass continues the trace
// of the annotation (see Traced). The keep function of a controller adds the fields that it reads.
func CachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	return &v1alpha1.Incident{
		TypeMeta: incident.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:              incident.Name,
			UID:               incident.UID,
			ResourceVersion:   incident.ResourceVersion,
			Generation:        incident.Generation,
			DeletionTimestamp: incident.DeletionTimestamp,
			Annotations:       tracing.OnlyAnnotation(incident.Annotations),
		},
		Status: v1alpha1.IncidentStatus{Conditions: incident.Status.Conditions},
	}
}

// OwnFinalizer returns finalizer when finalizers has it, else nil. A controller with a finalizer keeps only its own
// finalizer in its cache.
func OwnFinalizer(finalizers []string, finalizer string) []string {
	for _, f := range finalizers {
		if f == finalizer {
			return []string{finalizer}
		}
	}

	return nil
}

// TransformIncident returns the transform of the Incidents in the cache of a controller. It replaces each Incident
// with the part that keep returns. The cache then holds only the fields that the controller reads.
func TransformIncident(keep func(*v1alpha1.Incident) *v1alpha1.Incident) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		incident, ok := obj.(*v1alpha1.Incident)
		if !ok {
			return nil, fmt.Errorf("expected an Incident, got %T", obj)
		}

		return keep(incident), nil
	}
}

// Record applies section and condition to the status of incident. section is the section of the status that the stage
// of fieldOwner owns, and condition is the condition of the stage. The write is a server-side apply of the field
// manager fieldOwner. Record returns the reply of the API server, and does not try again: the controller runs the
// pass again after an error. The span of the pass gets an event with the stage and the condition of the write.
//
// The apply has no resourceVersion, so it does not conflict with a write of the spec or of another stage. The
// conditions are a list map by type, so the conditions of the other stages stay. The UID in the apply makes it fail on
// another object with the same name. The apply also fails on an Incident that is gone. A condition with no type stays
// out of the apply: the apply then removes the condition that the stage applied before. Thus a stage records its
// section with its current condition.
//
// The observedGeneration of the condition is the generation of incident, the Incident on which the pass decided. The
// stage after it reads this generation (see CaughtUp).
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.writeSection
func Record(ctx context.Context, c client.Client, incident *v1alpha1.Incident, fieldOwner string,
	section *v1alpha1.IncidentStatus, condition metav1.Condition) (*unstructured.Unstructured, error) {
	if condition.Type != "" {
		condition.ObservedGeneration = incident.Generation
		section.Conditions = []metav1.Condition{condition}
	}

	reply, err := kubeclient.ApplyStatus(ctx, c, incident, section, fieldOwner, false)
	if err != nil {
		return nil, fmt.Errorf("failed to record the status of the %s stage in Incident %s: %w", fieldOwner,
			incident.Name, err)
	}

	observeRecord(fieldOwner, incident, section, condition, time.Now())
	trace.SpanFromContext(ctx).AddEvent("stage.recorded", trace.WithAttributes(
		attribute.String(labelStage, fieldOwner), attribute.String("condition.type", condition.Type),
		attribute.String("condition.status", string(condition.Status)),
		attribute.String("condition.reason", condition.Reason)))

	keysAndValues := []any{"node", incident.Name, labelStage, fieldOwner}
	for _, condition := range section.Conditions {
		keysAndValues = append(keysAndValues, "condition", condition.Type, "status", condition.Status,
			"reason", condition.Reason, "message", condition.Message)
	}

	klog.FromContext(ctx).V(2).Info("Recorded the stage", keysAndValues...)

	return reply, nil
}

// LastWrites holds, by Incident name, the Incident that the last write of one stage returned. A pass reads the
// Incident from the cache of its manager. The write of another controller can queue the pass before the cache has the
// last write of the stage. Latest then gives the reply of that write. Thus a pass never decides on a state older than
// the last write of its stage. Without it, the quarantine stage can see no record of its own cordon. It then takes
// the cordon for a cordon of someone else, and never lifts it.
//
// Known limit: an entry stays until Latest finds the write or a later version in the cache, or until Forget removes
// it. Each change of an Incident queues a pass of the stage, so the next read comes soon after the cache has the
// write.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore
type LastWrites struct {
	// keep gives a reply the form of the Incidents in the cache of the stage.
	keep func(*v1alpha1.Incident) *v1alpha1.Incident

	written sync.Map
}

// NewLastWrites returns a LastWrites that keeps the part of each reply that keep returns: the part of an Incident that
// the cache of the stage keeps.
func NewLastWrites(keep func(*v1alpha1.Incident) *v1alpha1.Incident) *LastWrites {
	return &LastWrites{keep: keep}
}

// Remember keeps reply, the Incident that a write of the stage returned.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.writeSection
func (w *LastWrites) Remember(reply *unstructured.Unstructured) error {
	incident := &v1alpha1.Incident{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(reply.Object, incident); err != nil {
		return fmt.Errorf("failed to read the reply of the write of Incident %s: %w", reply.GetName(), err)
	}

	w.written.Store(incident.Name, w.keep(incident))

	return nil
}

// Latest returns a copy of the reply of the last write of the stage when the reply is a newer version of cached. cached
// is the Incident that the cache has. Else Latest returns cached, and it removes a reply that the cache has caught up
// with.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.View
func (w *LastWrites) Latest(cached *v1alpha1.Incident) *v1alpha1.Incident {
	entry, kept := w.written.Load(cached.Name)
	if !kept {
		return cached
	}

	if reply := entry.(*v1alpha1.Incident); reply.UID == cached.UID &&
		newer(reply.ResourceVersion, cached.ResourceVersion) {
		return reply.DeepCopy()
	}

	w.written.CompareAndDelete(cached.Name, entry)

	return cached
}

// Forget removes the reply of the Incident named name. A pass calls it when the cache has no such Incident.
func (w *LastWrites) Forget(name string) {
	w.written.Delete(name)
}

// newer reports whether resourceVersion a is newer than resourceVersion b. It returns false when a version is not a
// well-formed number, so Latest then returns the Incident of the cache.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: newer
func newer(a, b string) bool {
	c, err := resourceversion.CompareResourceVersion(a, b)

	return err == nil && c > 0
}
