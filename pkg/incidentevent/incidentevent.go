package incidentevent

import (
	"context"
	"errors"
	"hash/fnv"
	"math"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The limits of the Events of the recorder of one controller, in Events a second.
const (
	// WarningLimit is the most `Warning` Events a second.
	WarningLimit = 5
	// DefaultNormalLimit is the default of the most `Normal` Events a second: a flag of each controller sets it.
	DefaultNormalLimit = 5
)

// maxMessage is the most bytes of the message of an Event: the limit of the note of an events.k8s.io/v1 Event.
const maxMessage = 1024

// eventAction is the action of each Event, which the interface of the recorder needs and the core/v1 recorder drops.
const eventAction = "Reconcile"

// NewRecorder returns the core/v1 recorder of the Events of the controller component on clientset, and its stop.
func NewRecorder(
	ctx context.Context,
	clientset kubernetes.Interface,
	scheme *runtime.Scheme,
	component string,
	normalLimit float32,
) (record.EventRecorderLogger, func()) {
	broadcaster := record.NewBroadcaster(
		record.WithContext(context.WithoutCancel(ctx)),
		record.WithCorrelatorOptions(record.CorrelatorOptions{KeyFunc: hashedMessage}),
	)
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: clientset.CoreV1().Events("")})

	events := broadcaster.NewRecorder(scheme, corev1.EventSource{Component: component})
	normalBurst := int(math.Ceil(float64(normalLimit)))
	limitedEvents := &limited{
		recorder: events,
		warnings: flowcontrol.NewTokenBucketRateLimiter(WarningLimit, WarningLimit),
		normals:  flowcontrol.NewTokenBucketRateLimiter(normalLimit, normalBurst),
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

// limited is a recorder that drops each Event that the token bucket of its type does not let through, with no error.
type limited struct {
	// recorder writes the Events that the buckets let through.
	recorder record.EventRecorderLogger
	// warnings lets through at most WarningLimit `Warning` Events a second.
	warnings flowcontrol.RateLimiter
	// normals lets through the `Normal` Events of the limit of the controller.
	normals flowcontrol.RateLimiter
}

// bucketOf returns the token bucket of the Events of eventtype: the `Warning` Events never take a `Normal` token.
func (l *limited) bucketOf(eventtype string) flowcontrol.RateLimiter {
	if eventtype == corev1.EventTypeWarning {
		return l.warnings
	}

	return l.normals
}

// Event writes the Event when the bucket of its type has a token, and else drops it.
func (l *limited) Event(object runtime.Object, eventtype, reason, message string) {
	if l.bucketOf(eventtype).TryAccept() {
		l.recorder.Event(object, eventtype, reason, message)
	}
}

// Eventf writes the Event when the bucket of its type has a token, and else drops it.
func (l *limited) Eventf(object runtime.Object, eventtype, reason, messageFmt string, args ...any) {
	if l.bucketOf(eventtype).TryAccept() {
		l.recorder.Eventf(object, eventtype, reason, messageFmt, args...)
	}
}

// AnnotatedEventf writes the Event with the annotations when the bucket of its type has a token, and else drops it.
func (l *limited) AnnotatedEventf(
	object runtime.Object,
	annotations map[string]string,
	eventtype string,
	reason string,
	messageFmt string,
	args ...any,
) {
	if l.bucketOf(eventtype).TryAccept() {
		l.recorder.AnnotatedEventf(object, annotations, eventtype, reason, messageFmt, args...)
	}
}

// WithLogger returns the recorder with logger, and with the same buckets.
func (l *limited) WithLogger(logger klog.Logger) record.EventRecorderLogger {
	return &limited{
		recorder: l.recorder.WithLogger(logger),
		warnings: l.warnings,
		normals:  l.normals,
	}
}

// conditionState is the type and the reason of a condition.
type conditionState struct {
	// conditionType is the type of the condition.
	conditionType string
	// reason is the reason of the condition.
	reason string
}

// changeReasons are the reasons of the Events of the condition changes, by the type and the reason of the condition.
var changeReasons = map[conditionState]string{
	{incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonInProgress}:    "QuarantineInProgress",
	{incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded}:     "Quarantined",
	{incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonUnquarantined}: "Unquarantined",
	{incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonInProgress}:        "DrainInProgress",
	{incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonSucceeded}:         "Drained",
	{incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonFailed}:            "DrainFailed",
	{incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonStopped}:           "DrainStopped",
	{incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonInProgress}:   "LogCollectionInProgress",
	{incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonSucceeded}:    "LogsCollected",
	{incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonInProgress}:     "RemediationInProgress",
	{incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonSucceeded}:      "Remediated",
	{incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonFailed}:         "RemediationFailed",
}

// changeReason returns the reason of the Event of condition: from changeReasons, else its type and reason.
func changeReason(condition metav1.Condition) string {
	if reason, ok := changeReasons[conditionState{conditionType: condition.Type, reason: condition.Reason}]; ok {
		return reason
	}

	return condition.Type + condition.Reason
}

// wrapped is a reconciler that writes the Events of each pass on its Incident.
type wrapped struct {
	// reason is the reason of each `Warning` Event of the controller.
	reason string
	// reader reads the Incident of a failed pass, such as the cache of the manager.
	reader client.Reader
	// recorder writes the Events.
	recorder recorder.EventRecorder
	// reconciler runs the passes.
	reconciler reconcile.Reconciler
}

// Wrap returns reconciler with events: an Event for each condition change, and a `Warning` Event for an error.
func Wrap(
	reason string,
	reader client.Reader,
	events recorder.EventRecorder,
	reconciler reconcile.Reconciler,
) reconcile.Reconciler {
	return &wrapped{
		reason:     reason,
		reader:     reader,
		recorder:   events,
		reconciler: reconciler,
	}
}

// Reconcile runs a pass, then writes the Events of its changes, and of its error but a cancel or a conflict.
// Kubernetes: pkg/scheduler/schedule_one.go: Scheduler.handleSchedulingFailure
func (w *wrapped) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx, changes := stage.WithChanges(ctx)

	result, err := w.reconciler.Reconcile(ctx, req)

	for _, change := range changes.List() {
		eventType := corev1.EventTypeNormal

		failed := change.Condition.Reason == incidentv1alpha1.ReasonFailed
		if failed {
			eventType = corev1.EventTypeWarning
		}

		w.recorder.Eventf(
			change.Incident,
			nil,
			eventType,
			changeReason(change.Condition),
			eventAction,
			"%s",
			oneLine(change.Condition.Message),
		)
	}

	noWarning := err == nil || ctx.Err() != nil || errors.Is(err, context.Canceled) || apierrors.IsConflict(err)
	if noWarning {
		return result, err
	}

	incident := &incidentv1alpha1.Incident{}
	if w.reader.Get(ctx, req.NamespacedName, incident) != nil {
		return result, err
	}

	w.recorder.Eventf(incident, nil, corev1.EventTypeWarning, w.reason, eventAction, "%s", oneLine(err.Error()))

	return result, err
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
