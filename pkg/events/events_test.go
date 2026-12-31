package events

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

// recordCondition returns a reconcile that writes conditionType with reason and message, as a stage.
func recordCondition(conditionType, reason, message string) reconcile.Func {
	return func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		incident := &incidentv1alpha1.Incident{}
		if err := env.Client.Get(ctx, req.NamespacedName, incident); err != nil {
			return reconcile.Result{}, fmt.Errorf("failed to read the Incident: %w", err)
		}

		condition := incidentv1alpha1.StageCondition(incident, conditionType, reason, message)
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

var _ = Describe("The Warning Events of the failed reconciles", func() {
	It("write one Warning Event on the object of a failed reconcile, an Incident or a Node, with the reason of the "+
		"controller and the error on one line cut at 1,024 bytes, and none for a conflict",
		func(ctx SpecContext) {
			name := newIncident(ctx).Name

			events, stop := NewRecorder(ctx, env.Clientset, env.Scheme, "quarantine-controller")
			DeferCleanup(stop)

			failures := []error{
				apierrors.NewConflict(
					incidentv1alpha1.GroupVersion.WithResource("incidents").GroupResource(),
					name,
					errors.New("the object changed"),
				),
				errors.Join(errors.New(strings.Repeat("a", 600)), errors.New(strings.Repeat("b", 600))),
			}
			failedReconcile := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
				failure := failures[0]
				failures = failures[1:]

				return reconcile.Result{}, failure
			})
			wrapped := Wrap(
				"QuarantineReconcileFailed",
				&incidentv1alpha1.Incident{},
				env.Client,
				record.NewEventRecorderAdapter(events),
				failedReconcile,
			)

			for range 2 {
				_, err := wrapped.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
				Expect(err).To(HaveOccurred())
			}

			event := And(
				HaveField("Type", corev1.EventTypeWarning),
				HaveField("Reason", "QuarantineReconcileFailed"),
				HaveField("Message", strings.Repeat("a", 600)+"; "+strings.Repeat("b", 1024-602)),
				HaveField("Source.Component", "quarantine-controller"),
				HaveField("InvolvedObject.Kind", incidentv1alpha1.IncidentKind),
				HaveField("Count", BeEquivalentTo(1)),
			)
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name + "-node"}}
			Expect(env.Client.Create(ctx, node)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
			})

			nodeEvents, stopNodeEvents := NewRecorder(ctx, env.Clientset, env.Scheme, "newnode-controller")
			DeferCleanup(stopNodeEvents)

			failedNode := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
				return reconcile.Result{}, errors.New("failed to apply the condition NewNodeValidated")
			})
			wrappedNode := Wrap(
				"NewNodeReconcileFailed",
				&corev1.Node{},
				env.Client,
				record.NewEventRecorderAdapter(nodeEvents),
				failedNode,
			)

			_, err := wrappedNode.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: node.Name}})
			Expect(err).To(HaveOccurred())

			Eventually(ctx, eventsOf(ctx, node.Name)).Should(ConsistOf(And(
				HaveField("Type", corev1.EventTypeWarning),
				HaveField("Reason", "NewNodeReconcileFailed"),
				HaveField("Message", "failed to apply the condition NewNodeValidated"),
				HaveField("InvolvedObject.Kind", "Node"),
			)))
			Consistently(ctx, eventsOf(ctx, name)).
				WithTimeout(2 * time.Second).
				Should(ConsistOf(event))
		})
})

// recordQuarantined returns a reconcile that writes the condition Quarantined with reason and message.
func recordQuarantined(reason, message string) reconcile.Func {
	return recordCondition(incidentv1alpha1.ConditionQuarantined, reason, message)
}

// changeEvent matches an Event of a condition change of the quarantine stage with the type, the reason and the message.
func changeEvent(eventType, reason, message string) OmegaMatcher {
	return And(
		HaveField("Type", eventType),
		HaveField("Reason", reason),
		HaveField("Message", message),
		HaveField("Source.Component", "quarantine-controller"),
		HaveField("InvolvedObject.Kind", incidentv1alpha1.IncidentKind),
		HaveField("Count", BeEquivalentTo(1)),
	)
}

var _ = Describe("The Events of the condition changes", func() {
	It("write one Event on the Incident for each new status or reason of a condition that a reconcile writes, with "+
		"the reason of the change and the message of the condition on one line: Warning for the reason Failed, else "+
		"Normal, and none for a reconcile that changes no status and no reason",
		func(ctx SpecContext) {
			name := newIncident(ctx).Name

			events, stop := NewRecorder(ctx, env.Clientset, env.Scheme, "quarantine-controller")
			DeferCleanup(stop)

			noWrite := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
				return reconcile.Result{}, nil
			})
			reconcilers := []reconcile.Reconciler{
				recordQuarantined(incidentv1alpha1.ReasonInProgress, "Waiting for a breaker"),
				recordQuarantined(incidentv1alpha1.ReasonSucceeded, "Quarantined"),
				recordQuarantined(incidentv1alpha1.ReasonSucceeded, "Waiting for remediation"),
				noWrite,
				recordQuarantined(incidentv1alpha1.ReasonUnquarantined, "Unquarantined\nat last"),
				recordCondition(
					incidentv1alpha1.ConditionDrained,
					incidentv1alpha1.ReasonFailed,
					"Cannot drain: no drain plugin",
				),
			}

			for _, reconciler := range reconcilers {
				wrapped := Wrap(
					"QuarantineReconcileFailed",
					&incidentv1alpha1.Incident{},
					env.Client,
					record.NewEventRecorderAdapter(events),
					reconciler,
				)

				_, err := wrapped.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
				Expect(err).NotTo(HaveOccurred())
			}

			changes := ConsistOf(
				changeEvent(corev1.EventTypeNormal, "QuarantineInProgress", "Waiting for a breaker"),
				changeEvent(corev1.EventTypeNormal, "Quarantined", "Quarantined"),
				changeEvent(corev1.EventTypeNormal, "Unquarantined", "Unquarantined; at last"),
				changeEvent(corev1.EventTypeWarning, "DrainFailed", "Cannot drain: no drain plugin"),
			)
			Eventually(ctx, eventsOf(ctx, name)).Should(changes)
			Consistently(ctx, eventsOf(ctx, name)).
				WithTimeout(2 * time.Second).
				Should(changes)
		})

	It("drop the Normal Events over the limit of the controller, and keep the Warning budget for the failures",
		func(ctx SpecContext) {
			incident := newIncident(ctx)

			events, stop := NewRecorder(ctx, env.Clientset, env.Scheme, "quarantine-controller")
			DeferCleanup(stop)

			for number := range normalLimit + 3 {
				events.Eventf(incident, corev1.EventTypeNormal, "Quarantined", "change %d", number)
			}

			for number := range warningLimit {
				events.Eventf(incident, corev1.EventTypeWarning, "QuarantineReconcileFailed", "failure %d", number)
			}

			written := And(
				HaveEach(HaveField("Count", BeEquivalentTo(1))),
				WithTransform(eventTypes, Equal(map[string]int{
					corev1.EventTypeNormal:  normalLimit,
					corev1.EventTypeWarning: warningLimit,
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
