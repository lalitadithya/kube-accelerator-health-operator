package events

import (
	"context"
	"hash/fnv"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// NewRecorder returns the core/v1 recorder of the Events of the controller component on clientset, and its stop.
func NewRecorder(
	ctx context.Context,
	clientset kubernetes.Interface,
	scheme *runtime.Scheme,
	component string,
) (record.EventRecorderLogger, func()) {
	broadcaster := record.NewBroadcaster(
		record.WithContext(context.WithoutCancel(ctx)),
		record.WithCorrelatorOptions(record.CorrelatorOptions{KeyFunc: hashedMessage}),
	)
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: clientset.CoreV1().Events("")})

	events := broadcaster.NewRecorder(scheme, corev1.EventSource{Component: component})
	limitedEvents := &limited{
		recorder: events,
		warnings: flowcontrol.NewTokenBucketRateLimiter(warningLimit, warningLimit),
		normals:  flowcontrol.NewTokenBucketRateLimiter(normalLimit, normalLimit),
	}

	return limitedEvents, broadcaster.Shutdown
}

// hashedMessage returns the key of an Event by its reason, and a 64-bit hash of its message in place of the message.
func hashedMessage(event *corev1.Event) (string, string) {
	aggregateKey, message := record.EventAggregatorByReasonFunc(event)

	hash := fnv.New64a()
	hash.Write([]byte(message))

	return aggregateKey, strconv.FormatUint(hash.Sum64(), 16)
}

// changeReasons are the reasons of the Events of the condition changes, by the type and the reason of the condition.
var changeReasons = map[conditionState]string{
	{incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonInProgress}:    "QuarantineInProgress",
	{incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded}:     "Quarantined",
	{incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonUnquarantined}: "Unquarantined",
	{incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonInProgress}:        "DrainInProgress",
	{incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonSucceeded}:         "Drained",
	{incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonFailed}:            "DrainFailed",
	{incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonInProgress}:   "LogCollectionInProgress",
	{incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonSucceeded}:    "LogCollected",
	{incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonStarted}:        "RemediationStarted",
	{incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonInProgress}:     "RemediationInProgress",
	{incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonSucceeded}:      "Remediated",
	{incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonFailed}:         "RemediationFailed",
	{incidentv1alpha1.ConditionValidated, incidentv1alpha1.ReasonInProgress}:      "ValidationInProgress",
	{incidentv1alpha1.ConditionValidated, incidentv1alpha1.ReasonSucceeded}:       "Validated",
	{incidentv1alpha1.ConditionValidated, incidentv1alpha1.ReasonFailed}:          "ValidationFailed",
}

// changeReason returns the reason of the Event of condition: from changeReasons, else its type and reason.
func changeReason(condition metav1.Condition) string {
	if reason, ok := changeReasons[conditionState{conditionType: condition.Type, reason: condition.Reason}]; ok {
		return reason
	}

	return condition.Type + condition.Reason
}

// Wrap returns reconciler with Events on its object of kind: each condition change, and a `Warning` for an error.
func Wrap(
	reason string,
	kind client.Object,
	reader client.Reader,
	events recorder.EventRecorder,
	reconciler reconcile.Reconciler,
) reconcile.Reconciler {
	return &wrapped{
		reason:     reason,
		kind:       kind,
		reader:     reader,
		recorder:   events,
		reconciler: reconciler,
	}
}

// oneLine returns message on one line, cut at maxMessage bytes at the end of a character.
// Kubernetes: pkg/scheduler/schedule_one.go: truncateMessage
func oneLine(message string) string {
	joined := strings.ReplaceAll(message, "\n", "; ")
	if len(joined) <= maxMessage {
		return joined
	}

	return strings.ToValidUTF8(joined[:maxMessage], "")
}
