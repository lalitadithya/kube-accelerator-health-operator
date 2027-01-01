package drainrequests

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// OfPlan reports whether drainRequest is the request of plan: incident controls it, and it has the hash of plan.
func OfPlan(
	drainRequest *incidentv1alpha1.DrainRequest,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.DrainPlan,
) bool {
	ofIncident := metav1.IsControlledBy(drainRequest, incident)

	return ofIncident && drainRequest.Annotations[incidentv1alpha1.DrainPlanAnnotation] == planHash(plan)
}

// Create creates the DrainRequest of the node for podsToDrain of plan, or returns it when its name exists.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.createCustomDrain
// NVSentinel: node-drainer/pkg/customdrain/client.go: Client.CreateDrainCR
func Create(
	ctx context.Context,
	kubeClient client.Client,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.DrainPlan,
	namespace string,
	podsToDrain map[string][]string,
) (*incidentv1alpha1.DrainRequest, error) {
	logger := klog.FromContext(ctx)
	name := RequestName(incident.Spec.NodeMeta.Name)

	incidentRef, err := kubeclient.TypedReference(incident, kubeClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to refer to the Incident of the DrainRequest %s: %w", name, err)
	}

	drainRequest := &incidentv1alpha1.DrainRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Annotations: map[string]string{incidentv1alpha1.DrainPlanAnnotation: planHash(plan)},
		},
		Spec: incidentv1alpha1.DrainRequestSpec{
			IncidentRef: incidentRef,
			NodeName:    incident.Spec.NodeMeta.Name,
			Pods:        podsToDrain,
		},
	}

	err = controllerutil.SetControllerReference(
		incident,
		drainRequest,
		kubeClient.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to set the owner of the DrainRequest %s: %w", name, err)
	}

	err = kubeclient.Create(ctx, kubeClient, drainRequest, sharedtypes.DrainerController)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			logger.V(2).Info("Found the DrainRequest of the node at its create, before the cache has it: the drain waits",
				"node", drainRequest.Spec.NodeName,
				"drainRequest", name)

			return drainRequest, nil
		}

		return nil, fmt.Errorf("failed to create the DrainRequest %s: %w", name, err)
	}

	logger.V(2).Info("Created the DrainRequest", "node", drainRequest.Spec.NodeName, "drainRequest", name)

	return drainRequest, nil
}
