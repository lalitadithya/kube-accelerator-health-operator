package pod

import (
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Name returns the name of the pod of the Incident with the UID uid for a revision of its entry of entryType.
func Name(uid types.UID, entryType incidentv1alpha1.IncidentType, revision int32) string {
	return "log-collector-" + string(uid) + "-" + incidentv1alpha1.DNSName(string(entryType)) + "-" +
		strconv.FormatInt(int64(revision), 10)
}

// Build returns the pod name in namespace from template, on the node of incident, with the label and the deadline.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.launchLogCollectorJob
func Build(template *corev1.Pod, incident *incidentv1alpha1.Incident, name, namespace string) *corev1.Pod {
	pod := template.DeepCopy()
	pod.Name = name
	pod.Namespace = namespace
	pod.OwnerReferences = nil
	pod.Spec.NodeName = incident.Spec.NodeMeta.Name
	pod.Spec.ActiveDeadlineSeconds = new(int64(Timeout.Seconds()))

	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}

	pod.Labels[incidentv1alpha1.LogCollectorLabel] = incidentv1alpha1.LogCollectorLabelValue

	return pod
}

// Refused reports whether the API server refused the request itself, so that a retry gets the same answer.
func Refused(err error) bool {
	return apierrors.IsBadRequest(err) || apierrors.IsForbidden(err) || apierrors.IsNotFound(err) ||
		apierrors.IsRequestEntityTooLargeError(err) || apierrors.IsInvalid(err)
}
