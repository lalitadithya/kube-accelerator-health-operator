package events

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/klog/v2"
)

// limited is a recorder that drops each Event that the token bucket of its type does not let through, with no error.
type limited struct {
	// recorder writes the Events that the buckets let through.
	recorder record.EventRecorderLogger
	// warnings lets through at most warningLimit `Warning` Events a second.
	warnings flowcontrol.RateLimiter
	// normals lets through at most normalLimit `Normal` Events a second.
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
