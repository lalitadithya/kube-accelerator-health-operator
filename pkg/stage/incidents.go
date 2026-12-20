package stage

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

// CachedIncident returns the identity, the generation, the trace annotation and all the conditions of incident.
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

// OwnFinalizer returns a list with only finalizer when finalizers has it, else nil.
func OwnFinalizer(finalizers []string, finalizer string) []string {
	for _, f := range finalizers {
		if f == finalizer {
			return []string{finalizer}
		}
	}

	return nil
}

// TransformIncident returns the cache transform that replaces each Incident with the part that keep returns.
func TransformIncident(keep func(*v1alpha1.Incident) *v1alpha1.Incident) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		incident, ok := obj.(*v1alpha1.Incident)
		if !ok {
			return nil, fmt.Errorf("expected an Incident, got %T", obj)
		}

		return keep(incident), nil
	}
}

// Record applies section and condition, the status of the stage fieldOwner, to incident, and returns the reply.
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

// LastWrites holds the reply of the last write of one stage by Incident name, for the reads of a cache that lags.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore
type LastWrites struct {
	// keep gives a reply the form of the Incidents in the cache of the stage.
	keep func(*v1alpha1.Incident) *v1alpha1.Incident

	// written holds the last reply of each Incident, by name.
	written sync.Map
}

// NewLastWrites returns a LastWrites that keeps the part of each reply that keep returns.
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

// Latest returns a copy of the last reply when it is newer than cached, else it drops the reply and returns cached.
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

// Forget removes the reply of the Incident named name.
func (w *LastWrites) Forget(name string) {
	w.written.Delete(name)
}

// newer reports whether resourceVersion a is newer than b, and false when a version is not a well-formed number.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: newer
func newer(a, b string) bool {
	c, err := resourceversion.CompareResourceVersion(a, b)

	return err == nil && c > 0
}
