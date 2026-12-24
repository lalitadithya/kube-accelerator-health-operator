package failevent

import (
	"context"
	"errors"
	"hash/fnv"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
)

// Limit is the most Events a second of the recorder of one controller.
const Limit = 5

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
) (record.EventRecorderLogger, func()) {
	broadcaster := record.NewBroadcaster(
		record.WithContext(context.WithoutCancel(ctx)),
		record.WithCorrelatorOptions(record.CorrelatorOptions{KeyFunc: hashedMessage}),
	)
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: clientset.CoreV1().Events("")})

	events := broadcaster.NewRecorder(scheme, corev1.EventSource{Component: component})
	limitedEvents := &limited{
		recorder: events,
		bucket:   flowcontrol.NewTokenBucketRateLimiter(Limit, Limit),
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

// limited is a recorder that drops each Event that its token bucket does not let through, with no error.
type limited struct {
	// recorder writes the Events that the bucket lets through.
	recorder record.EventRecorderLogger
	// bucket lets through at most Limit Events a second.
	bucket flowcontrol.RateLimiter
}

// Event writes the Event when the bucket has a token, and else drops it.
func (l *limited) Event(object runtime.Object, eventtype, reason, message string) {
	if l.bucket.TryAccept() {
		l.recorder.Event(object, eventtype, reason, message)
	}
}

// Eventf writes the Event when the bucket has a token, and else drops it.
func (l *limited) Eventf(object runtime.Object, eventtype, reason, messageFmt string, args ...any) {
	if l.bucket.TryAccept() {
		l.recorder.Eventf(object, eventtype, reason, messageFmt, args...)
	}
}

// AnnotatedEventf writes the Event with the annotations when the bucket has a token, and else drops it.
func (l *limited) AnnotatedEventf(
	object runtime.Object,
	annotations map[string]string,
	eventtype string,
	reason string,
	messageFmt string,
	args ...any,
) {
	if l.bucket.TryAccept() {
		l.recorder.AnnotatedEventf(object, annotations, eventtype, reason, messageFmt, args...)
	}
}

// WithLogger returns the recorder with logger, and with the same bucket.
func (l *limited) WithLogger(logger klog.Logger) record.EventRecorderLogger {
	return &limited{
		recorder: l.recorder.WithLogger(logger),
		bucket:   l.bucket,
	}
}

// wrapped is a reconciler that writes a `Warning` Event on the Incident of each failed pass.
type wrapped struct {
	// reason is the reason of each Event of the controller.
	reason string
	// reader reads the Incident of a failed pass, such as the cache of the manager.
	reader client.Reader
	// recorder writes the Events.
	recorder recorder.EventRecorder
	// reconciler runs the passes.
	reconciler reconcile.Reconciler
}

// Wrap returns reconciler, with events to write one `Warning` Event with reason on the Incident of each failed pass.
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

// Reconcile runs a pass, and writes the Event of its error, but not for a canceled context, a conflict or no Incident.
// Kubernetes: pkg/scheduler/schedule_one.go: Scheduler.handleSchedulingFailure
func (w *wrapped) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	result, err := w.reconciler.Reconcile(ctx, req)

	noEvent := err == nil || ctx.Err() != nil || errors.Is(err, context.Canceled) || apierrors.IsConflict(err)
	if noEvent {
		return result, err
	}

	incident := &incidentv1alpha1.Incident{}
	if w.reader.Get(ctx, req.NamespacedName, incident) != nil {
		return result, err
	}

	w.recorder.Eventf(incident, nil, corev1.EventTypeWarning, w.reason, eventAction, "%s", oneLine(err))

	return result, err
}

// oneLine returns the message of err on one line, cut at maxMessage bytes at the end of a character.
// Kubernetes: pkg/scheduler/schedule_one.go: truncateMessage
func oneLine(err error) string {
	message := strings.ReplaceAll(err.Error(), "\n", "; ")
	if len(message) <= maxMessage {
		return message
	}

	return strings.ToValidUTF8(message[:maxMessage], "")
}
