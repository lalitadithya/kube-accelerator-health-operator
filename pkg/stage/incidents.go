package stage

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Record applies status and condition to incident as the stage fieldOwner, and returns the reply.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore.go: nodeStore.writeSection
func Record(
	ctx context.Context,
	kubeClient client.Client,
	incident *incidentv1alpha1.Incident,
	fieldOwner string,
	status *incidentv1alpha1.IncidentStatus,
	condition metav1.Condition,
) (*unstructured.Unstructured, error) {
	logger := klog.FromContext(ctx)

	if condition.Type != "" {
		status.Conditions = []metav1.Condition{condition}
	}

	reply, err := kubeclient.ApplyStatus(ctx, kubeClient, incident, status, fieldOwner, false)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to record the status of the %s stage in Incident %s: %w",
			fieldOwner,
			incident.Name,
			err,
		)
	}

	observeRecord(fieldOwner, incident, condition, time.Now())
	AddChange(ctx, incident, incident.Status.Conditions, condition)

	span := trace.SpanFromContext(ctx)
	span.AddEvent("stage.recorded", trace.WithAttributes(
		attribute.String(sharedtypes.MetricsLabelStage, fieldOwner),
		attribute.String("condition.type", condition.Type),
		attribute.String("condition.status", string(condition.Status)),
		attribute.String("condition.reason", condition.Reason),
	))

	logger.V(2).Info("Recorded the stage",
		"node", incident.Spec.NodeMeta.Name,
		sharedtypes.MetricsLabelStage, fieldOwner,
		"condition", condition.Type,
		"status", condition.Status,
		"reason", condition.Reason,
		"message", condition.Message)

	return reply, nil
}
