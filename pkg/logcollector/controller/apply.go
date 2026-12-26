package controller

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// podTimeout is the time from the creation of a pod to its end: the activeDeadlineSeconds of the pod.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkLogCollectorTimedOut
const podTimeout = 5 * time.Minute

// podLabelValue is the value of the label incidentv1alpha1.LogCollectorLabel of each pod of the stage.
const podLabelValue = "true"

// collectingMessage starts the message of LogCollected while the pod of the plan runs: the name of the pod follows.
const collectingMessage = "Collecting the logs of the node in the pod "

// PodName returns the name of the pod of the Incident with the UID uid for an occurrence of its entry of entryType.
func PodName(uid types.UID, entryType incidentv1alpha1.IncidentType, occurrence int32) string {
	return "log-collector-" + string(uid) + "-" + strings.ToLower(string(entryType)) + "-" +
		strconv.FormatInt(int64(occurrence), 10)
}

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
		return logCollectedCondition(incident, reasonSucceeded, "No rule turns the log collection on"), 0, nil
	}

	name := PodName(incident.UID, plan.Type, plan.Occurrence)
	pod := &corev1.Pod{}

	err := r.client.Get(ctx, client.ObjectKey{Namespace: r.namespace, Name: name}, pod)

	switch {
	case apierrors.IsNotFound(err):
		return r.createPod(ctx, incident, name)
	case err != nil:
		err = fmt.Errorf("failed to read the pod %s from the cache: %w", name, err)

		return logCollectedCondition(incident, reasonRunning, collectingMessage+name+": "+err.Error()), 0, err
	case pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed:
		return logCollectedCondition(incident, reasonSucceeded, fmt.Sprintf(
			"The pod %s of the log collection ended with the phase %s",
			name,
			pod.Status.Phase,
		)), 0, nil
	}

	deadline := pod.CreationTimestamp.Add(podTimeout)
	if now := r.clock.Now(); now.Before(deadline) {
		return logCollectedCondition(incident, reasonRunning, collectingMessage+name), deadline.Sub(now), nil
	}

	return logCollectedCondition(incident, reasonSucceeded, fmt.Sprintf(
		"The pod %s of the log collection timed out after %s",
		name,
		podTimeout,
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

	pod := r.pod.DeepCopy()
	pod.Name = name
	pod.Namespace = r.namespace
	pod.OwnerReferences = nil
	pod.Spec.NodeName = incidentv1alpha1.NodeName(&incident.Spec)
	pod.Spec.ActiveDeadlineSeconds = new(int64(podTimeout.Seconds()))

	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}

	pod.Labels[incidentv1alpha1.LogCollectorLabel] = podLabelValue

	err := controllerutil.SetControllerReference(
		incident,
		pod,
		r.client.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		err = fmt.Errorf("failed to set the owner of the pod %s: %w", name, err)

		return logCollectedCondition(incident, reasonRunning, collectingMessage+name+": "+err.Error()), 0, err
	}

	created, err := kubeclient.ApplyControlled(ctx, r.client, r.client, incident, pod, Name)

	switch {
	case refused(err):
		logger.Error(err, "The API server refused the pod of the log collection, so the remediation goes on",
			"node", pod.Spec.NodeName,
			"pod", name)

		return logCollectedCondition(incident, reasonSucceeded, fmt.Sprintf(
			"The API server refused the pod %s of the log collection: %v",
			name,
			err,
		)), 0, nil
	case err != nil:
		err = fmt.Errorf("failed to create the pod %s: %w", name, err)

		return logCollectedCondition(incident, reasonRunning, collectingMessage+name+": "+err.Error()), 0, err
	}

	logger.V(2).Info("Created the pod of the log collection", "node", pod.Spec.NodeName, "pod", name, "created", created)

	return logCollectedCondition(incident, reasonRunning, collectingMessage+name), podTimeout, nil
}

// refused reports whether the API server refused the request itself, so that a retry gets the same answer.
func refused(err error) bool {
	return apierrors.IsBadRequest(err) || apierrors.IsForbidden(err) || apierrors.IsNotFound(err) ||
		apierrors.IsRequestEntityTooLargeError(err) || apierrors.IsInvalid(err)
}
