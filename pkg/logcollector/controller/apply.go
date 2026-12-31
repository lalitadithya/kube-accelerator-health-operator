package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	logcollectorpod "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/pod"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// apply makes the pod of plan when it does not exist, and returns Succeeded for an ended, timed-out or refused pod.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.RunLogCollectorJob
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkLogCollectorStatus
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkLogCollectorComplete
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkLogCollectorFailed
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkLogCollectorTimedOut
func (r *Reconciler) apply(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.LogCollectionPlan,
) (metav1.Condition, time.Duration, error) {
	if plan == nil {
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonSucceeded,
			"No rule turns the log collection on",
		), 0, nil
	}

	name := logcollectorpod.Name(incident.UID, plan.Type, plan.Revision)
	pod := &corev1.Pod{}

	err := r.client.Get(ctx, client.ObjectKey{Namespace: r.namespace, Name: name}, pod)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return r.createPod(ctx, incident, name)
		}

		err = fmt.Errorf("failed to read the pod %s from the cache: %w", name, err)

		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			collectingMessage+name+": "+err.Error(),
		), 0, err
	}

	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return incidentv1alpha1.StageCondition(incident, conditionType, incidentv1alpha1.ReasonSucceeded, fmt.Sprintf(
			"The pod %s of the log collection ended with the phase %s",
			name,
			pod.Status.Phase,
		)), 0, nil
	}

	deadline := pod.CreationTimestamp.Add(logcollectorpod.Timeout)
	if now := r.clock.Now(); now.Before(deadline) {
		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			collectingMessage+name,
		), deadline.Sub(now), nil
	}

	return incidentv1alpha1.StageCondition(incident, conditionType, incidentv1alpha1.ReasonSucceeded, fmt.Sprintf(
		"The pod %s of the log collection timed out after %s",
		name,
		logcollectorpod.Timeout,
	)), 0, nil
}

// createPod creates the pod name of the pod file with the trace context: InProgress, or Succeeded for a refused pod.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.launchLogCollectorJob
func (r *Reconciler) createPod(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	name string,
) (metav1.Condition, time.Duration, error) {
	logger := klog.FromContext(ctx)

	pod := logcollectorpod.Build(r.pod, incident, name, r.namespace)

	err := controllerutil.SetControllerReference(
		incident,
		pod,
		r.client.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		err = fmt.Errorf("failed to set the owner of the pod %s: %w", name, err)

		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			collectingMessage+name+": "+err.Error(),
		), 0, err
	}

	err = kubeclient.Create(ctx, r.client, pod, sharedtypes.LogCollectorController)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			logger.V(2).Info("Found the pod of the log collection at its create, before the cache has it",
				"node", pod.Spec.NodeName,
				"pod", name)

			return incidentv1alpha1.StageCondition(
				incident,
				conditionType,
				incidentv1alpha1.ReasonInProgress,
				collectingMessage+name,
			), 0, nil
		}

		if logcollectorpod.Refused(err) {
			logger.Error(err, "The API server refused the pod of the log collection, so the remediation goes on",
				"node", pod.Spec.NodeName,
				"pod", name)

			return incidentv1alpha1.StageCondition(incident, conditionType, incidentv1alpha1.ReasonSucceeded, fmt.Sprintf(
				"The API server refused the pod %s of the log collection: %v",
				name,
				err,
			)), 0, nil
		}

		err = fmt.Errorf("failed to create the pod %s: %w", name, err)

		return incidentv1alpha1.StageCondition(
			incident,
			conditionType,
			incidentv1alpha1.ReasonInProgress,
			collectingMessage+name+": "+err.Error(),
		), 0, err
	}

	logger.V(2).Info("Created the pod of the log collection", "node", pod.Spec.NodeName, "pod", name)

	return incidentv1alpha1.StageCondition(
		incident,
		conditionType,
		incidentv1alpha1.ReasonInProgress,
		collectingMessage+name,
	), logcollectorpod.Timeout, nil
}
