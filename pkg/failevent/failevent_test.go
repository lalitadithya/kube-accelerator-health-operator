package failevent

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
)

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
