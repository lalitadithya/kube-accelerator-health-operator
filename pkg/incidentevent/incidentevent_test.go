package incidentevent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// newIncident creates an Incident with a new name, deletes it after the spec, and returns it.
func newIncident(ctx context.Context) *incidentv1alpha1.Incident {
	GinkgoHelper()

	name := "events-" + utilrand.String(6)
	incident := &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.IncidentSpec{
			NodeMeta: &incidentv1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")},
		},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return incident
}

// recordCondition returns a pass that writes the condition conditionType with status, reason and message, as a stage.
func recordCondition(conditionType string, status metav1.ConditionStatus, reason, message string) reconcile.Func {
	return func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		incident := &incidentv1alpha1.Incident{}
		if err := env.Client.Get(ctx, req.NamespacedName, incident); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to read the Incident: %w", err)
		}

		condition := incidentv1alpha1.StageCondition(incident, conditionType, status, reason, message)
		_, err := stage.Record(ctx, env.Client, incident, "stage", &incidentv1alpha1.IncidentStatus{}, condition)

		return reconcile.Result{}, err
	}
}

// eventsOf returns the Events of the Incident name, which go to the namespace default.
func eventsOf(ctx context.Context, name string) func() ([]corev1.Event, error) {
	return func() ([]corev1.Event, error) {
		events := env.Clientset.CoreV1().Events(metav1.NamespaceDefault)

		list, err := events.List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.name=" + name})
		if err != nil {
			return nil, fmt.Errorf("failed to list the Events: %w", err)
		}

		return list.Items, nil
	}
}

var _ = Describe("The Warning Events of the failed passes", func() {
	It("write one Warning Event on the Incident of a failed pass, with the reason of the controller and the error "+
		"on one line cut at 1,024 bytes, and none for a conflict",
		func(ctx SpecContext) {
			name := newIncident(ctx).Name

			events, stop := NewRecorder(ctx, env.Clientset, env.Scheme, "quarantine-controller", DefaultNormalLimit)
			DeferCleanup(stop)

			failures := []error{
				apierrors.NewConflict(
					incidentv1alpha1.GroupVersion.WithResource("incidents").GroupResource(),
					name,
					errors.New("the object changed"),
				),
				errors.Join(errors.New(strings.Repeat("a", 600)), errors.New(strings.Repeat("b", 600))),
			}
			pass := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
				failure := failures[0]
				failures = failures[1:]

				return reconcile.Result{}, failure
			})
			wrapped := Wrap("QuarantinePassFailed", env.Client, record.NewEventRecorderAdapter(events), pass)

			for range 2 {
				_, err := wrapped.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
				Expect(err).To(HaveOccurred())
			}

			event := And(
				HaveField("Type", corev1.EventTypeWarning),
				HaveField("Reason", "QuarantinePassFailed"),
				HaveField("Message", strings.Repeat("a", 600)+"; "+strings.Repeat("b", 1024-602)),
				HaveField("Source.Component", "quarantine-controller"),
				HaveField("InvolvedObject.Kind", "Incident"),
				HaveField("Count", BeEquivalentTo(1)),
			)
			Eventually(ctx, eventsOf(ctx, name)).Should(ConsistOf(event))
			Consistently(ctx, eventsOf(ctx, name)).
				WithTimeout(2 * time.Second).
				Should(ConsistOf(event))
		})
})

// recordQuarantined returns a pass that writes the condition Quarantined with status, reason and message.
func recordQuarantined(status metav1.ConditionStatus, reason, message string) reconcile.Func {
	return recordCondition(incidentv1alpha1.ConditionQuarantined, status, reason, message)
}

// changeEvent matches an Event of a condition change of the quarantine stage with the type, the reason and the message.
func changeEvent(eventType, reason, message string) OmegaMatcher {
	return And(
		HaveField("Type", eventType),
		HaveField("Reason", reason),
		HaveField("Message", message),
		HaveField("Source.Component", "quarantine-controller"),
		HaveField("InvolvedObject.Kind", "Incident"),
		HaveField("Count", BeEquivalentTo(1)),
	)
}

var _ = Describe("The Events of the condition changes", func() {
	It("write one Normal Event on the Incident for each new status or reason of a condition that a pass writes, "+
		"with the reason of the change and the message of the condition on one line, and none for a pass that "+
		"changes no status and no reason",
		func(ctx SpecContext) {
			name := newIncident(ctx).Name

			events, stop := NewRecorder(ctx, env.Clientset, env.Scheme, "quarantine-controller", DefaultNormalLimit)
			DeferCleanup(stop)

			noWrite := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
				return reconcile.Result{}, nil
			})
			passes := []reconcile.Reconciler{
				recordQuarantined(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "Waiting for a breaker"),
				recordQuarantined(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "Quarantined"),
				recordQuarantined(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "Waiting for remediation"),
				noWrite,
				recordQuarantined(metav1.ConditionFalse, incidentv1alpha1.ReasonUnquarantined, "Unquarantined\nat last"),
			}

			for _, pass := range passes {
				wrapped := Wrap("QuarantinePassFailed", env.Client, record.NewEventRecorderAdapter(events), pass)

				_, err := wrapped.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
				Expect(err).NotTo(HaveOccurred())
			}

			changes := ConsistOf(
				changeEvent(corev1.EventTypeNormal, "QuarantineInProgress", "Waiting for a breaker"),
				changeEvent(corev1.EventTypeNormal, "Quarantined", "Quarantined"),
				changeEvent(corev1.EventTypeNormal, "Unquarantined", "Unquarantined; at last"),
			)
			Eventually(ctx, eventsOf(ctx, name)).Should(changes)
			Consistently(ctx, eventsOf(ctx, name)).
				WithTimeout(2 * time.Second).
				Should(changes)
		})

	It("write a change to the reason Failed as one Warning Event with the reason of the change, and no Normal Event",
		func(ctx SpecContext) {
			name := newIncident(ctx).Name

			events, stop := NewRecorder(ctx, env.Clientset, env.Scheme, "quarantine-controller", DefaultNormalLimit)
			DeferCleanup(stop)

			failed := recordCondition(
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"Cannot drain: no drain plugin",
			)
			wrapped := Wrap("QuarantinePassFailed", env.Client, record.NewEventRecorderAdapter(events), failed)

			_, err := wrapped.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
			Expect(err).NotTo(HaveOccurred())

			drainFailed := ConsistOf(changeEvent(corev1.EventTypeWarning, "DrainFailed", "Cannot drain: no drain plugin"))
			Eventually(ctx, eventsOf(ctx, name)).Should(drainFailed)
			Consistently(ctx, eventsOf(ctx, name)).
				WithTimeout(2 * time.Second).
				Should(drainFailed)
		})

	It("drop the Normal Events over the limit of the controller, and keep the Warning budget for the failures",
		func(ctx SpecContext) {
			incident := newIncident(ctx)

			events, stop := NewRecorder(ctx, env.Clientset, env.Scheme, "quarantine-controller", 1)
			DeferCleanup(stop)

			for number := range 6 {
				events.Eventf(incident, corev1.EventTypeNormal, "Quarantined", "change %d", number)
			}

			for number := range WarningLimit {
				events.Eventf(incident, corev1.EventTypeWarning, "QuarantinePassFailed", "failure %d", number)
			}

			written := And(
				HaveEach(HaveField("Count", BeEquivalentTo(1))),
				WithTransform(eventTypes, Equal(map[string]int{
					corev1.EventTypeNormal:  1,
					corev1.EventTypeWarning: WarningLimit,
				})),
			)
			Eventually(ctx, eventsOf(ctx, incident.Name)).Should(written)
			Consistently(ctx, eventsOf(ctx, incident.Name)).
				WithTimeout(2 * time.Second).
				Should(written)
		})
})

// eventTypes returns the number of the Events of each type.
func eventTypes(events []corev1.Event) map[string]int {
	counts := map[string]int{}
	for _, event := range events {
		counts[event.Type]++
	}

	return counts
}
