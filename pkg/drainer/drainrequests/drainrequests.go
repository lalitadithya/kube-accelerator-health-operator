package drainrequests

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Find returns the DrainRequest that a drain of incident waits for, and true when the request name is complete.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.readCustomDrains
func Find(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	incident *incidentv1alpha1.Incident,
	name string,
) (*incidentv1alpha1.DrainRequest, bool, error) {
	logger := klog.FromContext(ctx)

	drainRequests := &incidentv1alpha1.DrainRequestList{}

	err := reader.List(
		ctx,
		drainRequests,
		client.InNamespace(namespace),
		client.MatchingFields{healthcache.DrainRequestIncidentField: string(incident.UID)},
	)
	if err != nil {
		return nil, false, fmt.Errorf("failed to list the DrainRequests from the cache: %w", err)
	}

	var running *incidentv1alpha1.DrainRequest

	for _, drainRequest := range drainRequests.Items {
		complete := meta.IsStatusConditionTrue(drainRequest.Status.Conditions, incidentv1alpha1.ConditionDrainComplete)

		switch {
		case drainRequest.Name == name && complete:
			return nil, true, nil
		case drainRequest.Name == name:
			return &drainRequest, false, nil
		case !complete:
			running = &drainRequest
		}
	}

	if running != nil {
		logger.V(2).Info("Another DrainRequest is in progress for this node, waiting",
			"node", incident.Spec.NodeMeta.Name,
			"drainRequest", name,
			"running", running.Name)
	}

	return running, false, nil
}

// Create creates the DrainRequest name for podsToDrain, which incident controls, or returns it when it exists.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.createCustomDrain
// NVSentinel: node-drainer/pkg/customdrain/client.go: Client.CreateDrainCR
func Create(
	ctx context.Context,
	kubeClient client.Client,
	incident *incidentv1alpha1.Incident,
	namespace string,
	name string,
	podsToDrain map[string][]string,
) (*incidentv1alpha1.DrainRequest, error) {
	logger := klog.FromContext(ctx)

	incidentRef, err := kubeclient.TypedReference(incident, kubeClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to refer to the Incident of the DrainRequest %s: %w", name, err)
	}

	drainRequest := &incidentv1alpha1.DrainRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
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
			logger.V(2).Info("Found the DrainRequest at its create, before the cache has it",
				"node", drainRequest.Spec.NodeName,
				"drainRequest", name)

			return drainRequest, nil
		}

		return nil, fmt.Errorf("failed to create the DrainRequest %s: %w", name, err)
	}

	logger.V(2).Info("Created the DrainRequest", "node", drainRequest.Spec.NodeName, "drainRequest", name)

	return drainRequest, nil
}
