package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// hashLength is the number of hex digits of the hash of the scope of a plan in the name of a DrainRequest.
const hashLength = 16

// drainRequestName returns the name drain-<node>-<hash> of the DrainRequest of plan, from the Incident UID and plan.
// NVSentinel: node-drainer/pkg/customdrain/types.go: GenerateCRName
func drainRequestName(incident *incidentv1alpha1.Incident, plan *incidentv1alpha1.DrainPlan) string {
	scope := string(incident.UID) + "/" + string(plan.Type) + "/" + strconv.FormatInt(int64(plan.Occurrence), 10)
	for _, device := range plan.Devices {
		scope += "/" + device.Kind + "/" + device.Match
	}

	sum := sha256.Sum256([]byte(scope))

	return fmt.Sprintf("drain-%s-%s", incidentv1alpha1.NodeName(&incident.Spec), hex.EncodeToString(sum[:])[:hashLength])
}

// runExternalDrain gives the pods of the mode External to a drain plugin, and returns the DrainRequest it waits for.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.readCustomDrains
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runCustomDrain
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.evaluateCustomDrain
func (r *Reconciler) runExternalDrain(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.DrainPlan,
	podsToDrain map[string][]string,
) (*incidentv1alpha1.DrainRequest, error) {
	logger := klog.FromContext(ctx)
	name := drainRequestName(incident, plan)

	drainRequests := &incidentv1alpha1.DrainRequestList{}

	err := r.client.List(
		ctx,
		drainRequests,
		client.InNamespace(r.namespace),
		client.MatchingFields{healthcache.DrainRequestIncidentField: string(incident.UID)},
	)
	if err != nil {
		return nil, fmt.Errorf("failed to list the DrainRequests from the cache: %w", err)
	}

	var running *incidentv1alpha1.DrainRequest

	for _, drainRequest := range drainRequests.Items {
		complete := meta.IsStatusConditionTrue(drainRequest.Status.Conditions, incidentv1alpha1.ConditionDrainComplete)

		switch {
		case drainRequest.Name == name && complete:
			return nil, nil
		case drainRequest.Name == name:
			return &drainRequest, nil
		case !complete:
			running = &drainRequest
		}
	}

	switch {
	case running != nil:
		logger.V(2).Info("Another DrainRequest is in progress for this node, waiting",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"drainRequest", name,
			"running", running.Name)

		return running, nil
	case len(podsToDrain) == 0:
		return nil, nil
	}

	return r.createDrainRequest(ctx, incident, name, podsToDrain)
}

// createDrainRequest creates the DrainRequest name for podsToDrain, from the first open impact of incident.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.createCustomDrain
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: heldFaultOf
// NVSentinel: node-drainer/pkg/customdrain/client.go: Client.CreateDrainCR
func (r *Reconciler) createDrainRequest(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	name string,
	podsToDrain map[string][]string,
) (*incidentv1alpha1.DrainRequest, error) {
	logger := klog.FromContext(ctx)

	entry := stage.SelectedEntry(&incident.Spec)
	if entry == nil {
		return nil, fmt.Errorf("the Incident %s has no open entry for the DrainRequest %s", incident.Name, name)
	}

	drainRequest := &incidentv1alpha1.DrainRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: r.namespace},
		Spec: incidentv1alpha1.DrainRequestSpec{
			NodeName:      incidentv1alpha1.NodeName(&incident.Spec),
			HealthEventID: incident.Name,
			PodsToDrain:   podsToDrain,
		},
	}

	for _, impact := range entry.Impact {
		entity, ok := incidentv1alpha1.ImpactEntity(entry, &impact)
		impacted := incidentv1alpha1.EntityImpacted{Type: entity.Kind, Value: entity.Match}

		if ok && !slices.Contains(drainRequest.Spec.EntitiesImpacted, impacted) {
			drainRequest.Spec.EntitiesImpacted = append(drainRequest.Spec.EntitiesImpacted, impacted)
		}
	}

	for _, impact := range entry.Impact {
		if impact.Resolved {
			continue
		}

		drainRequest.Spec.CheckName = impact.Reason

		if len(impact.RecoveryLadder) > 0 {
			drainRequest.Spec.RecommendedAction = impact.RecoveryLadder[0].Action
		}

		break
	}

	err := controllerutil.SetControllerReference(
		incident,
		drainRequest,
		r.client.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to set the owner of the DrainRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(ctx, r.client, r.client, incident, drainRequest, Name)
	if err != nil {
		return nil, fmt.Errorf("failed to create the DrainRequest %s: %w", name, err)
	}

	logger.V(2).Info("Created the DrainRequest",
		"node", drainRequest.Spec.NodeName,
		"drainRequest", name,
		"created", created)

	return drainRequest, nil
}
