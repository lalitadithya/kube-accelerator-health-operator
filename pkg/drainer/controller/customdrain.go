package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// hashLength is the number of hex digits of the hash of the scope of a plan in the name of a DrainRequest.
const hashLength = 16

// generateCRName returns the name drain-<node>-<hash> of the DrainRequest of plan, from the Incident UID and devices.
// NVSentinel: node-drainer/pkg/customdrain/types.go: GenerateCRName
func generateCRName(incident *v1alpha1.Incident, plan *v1alpha1.DrainPlan) string {
	scope := string(incident.UID)
	for _, device := range plan.Devices {
		scope += "/" + device.Kind + "/" + device.Match
	}

	sum := sha256.Sum256([]byte(scope))

	return fmt.Sprintf("drain-%s-%s", v1alpha1.NodeName(&incident.Spec), hex.EncodeToString(sum[:])[:hashLength])
}

// runCustomDrain gives the pods of the mode External to a drain plugin, and returns the DrainRequest that it waits for.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.readCustomDrains
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runCustomDrain
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.evaluateCustomDrain
func (r *Reconciler) runCustomDrain(ctx context.Context, incident *v1alpha1.Incident, plan *v1alpha1.DrainPlan,
	podsToDrain map[string][]string) (*v1alpha1.DrainRequest, error) {
	name := generateCRName(incident, plan)

	list := &v1alpha1.DrainRequestList{}
	if err := r.client.List(ctx, list, client.InNamespace(r.namespace)); err != nil {
		return nil, fmt.Errorf("failed to list the DrainRequests from the cache: %w", err)
	}

	var running *v1alpha1.DrainRequest

	for _, request := range list.Items {
		if !metav1.IsControlledBy(&request, incident) {
			continue
		}

		complete := meta.IsStatusConditionTrue(request.Status.Conditions, v1alpha1.ConditionDrainComplete)

		switch {
		case request.Name == name && complete:
			return nil, nil
		case request.Name == name:
			return &request, nil
		case !complete:
			running = &request
		}
	}

	switch {
	case len(podsToDrain) == 0:
		return nil, nil
	case running != nil:
		klog.FromContext(ctx).V(2).Info("Another drain CR is in progress for this node, waiting", "node",
			v1alpha1.NodeName(&incident.Spec), "crName", name, "running", running.Name)

		return running, nil
	}

	return r.createCustomDrain(ctx, incident, name, podsToDrain)
}

// createCustomDrain creates the DrainRequest name for podsToDrain, from the first open fault of incident.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.createCustomDrain
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: heldFaultOf
// NVSentinel: node-drainer/pkg/customdrain/client.go: Client.CreateDrainCR
func (r *Reconciler) createCustomDrain(ctx context.Context, incident *v1alpha1.Incident, name string,
	podsToDrain map[string][]string) (*v1alpha1.DrainRequest, error) {
	failure := stage.SelectedEntry(&incident.Spec)
	if failure == nil {
		return nil, fmt.Errorf("the Incident %s has no open failure for the DrainRequest %s", incident.Name, name)
	}

	request := &v1alpha1.DrainRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: r.namespace},
		Spec: v1alpha1.DrainRequestSpec{NodeName: v1alpha1.NodeName(&incident.Spec), HealthEventID: incident.Name,
			PodsToDrain: podsToDrain},
	}

	for _, impact := range failure.Impact {
		entity, ok := v1alpha1.ImpactEntity(failure, &impact)
		impacted := v1alpha1.EntityImpacted{Type: entity.Kind, Value: entity.Match}

		if ok && !slices.Contains(request.Spec.EntitiesImpacted, impacted) {
			request.Spec.EntitiesImpacted = append(request.Spec.EntitiesImpacted, impacted)
		}
	}

	if open := slices.IndexFunc(failure.Impact, func(impact v1alpha1.Impact) bool { return !impact.Resolved }); open >= 0 {
		request.Spec.CheckName = failure.Impact[open].Reason

		if ladder := failure.Impact[open].RecoveryLadder; len(ladder) > 0 {
			request.Spec.RecommendedAction = ladder[0].Action
		}
	}

	if err := controllerutil.SetControllerReference(incident, request, r.client.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return nil, fmt.Errorf("failed to set the owner of the DrainRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(ctx, r.client, r.client, incident, request, Name)
	if err != nil {
		return nil, fmt.Errorf("failed to create the DrainRequest %s: %w", name, err)
	}

	klog.FromContext(ctx).V(2).Info("Created custom drain CR", "node", request.Spec.NodeName, "crName", name,
		"created", created)

	return request, nil
}
