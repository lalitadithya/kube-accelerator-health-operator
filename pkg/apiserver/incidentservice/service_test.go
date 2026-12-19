package incidentservice

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// createNode creates the Node named name, and deletes it after the spec.
func createNode(ctx context.Context, name string) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).
			To(Succeed())
	})

	return node
}

// cleanupIncident deletes the Incident named name after the spec.
func cleanupIncident(name string) {
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{
			Name: name}}))).To(Succeed())
	})
}

// failure is a critical failure of the node named node, as a health check reports it, with the reason.
func failure(node, reason string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: ComponentKindNode,
			Identifier: &incidentv1.Impact_Name{Name: node}, Node: node},
		Agent:  "health-check",
		Reason: reason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
		},
	}
}

// recovery is the end of the failure of failure.
func recovery(node, reason string) *incidentv1.Incident {
	incident := failure(node, reason)
	incident.Status = incidentv1.IncidentStatus_RESOLVED
	incident.RecoveryLadder = nil

	return incident
}

// newService returns an IncidentService that writes the Incidents with the client of the suite, and creates the
// IncidentReports with history. It has no safeguards: it drops only the INFO and the dry-run incidents.
func newService(history bool) *IncidentService {
	return NewIncidentService(env.Client, env.Client, history, nil)
}

// report sends the incidents to s in one batch.
func report(ctx context.Context, s *IncidentService, incidents ...*incidentv1.Incident) error {
	_, err := s.Report(ctx, &incidentv1.Incidents{Version: 1, Incidents: incidents})

	return err
}

// reportAgain sends the incidents to s in one batch, and then the same batch again. The second batch changes no
// Incident, so its reply waits for its report path: the reports of the incidents exist when it returns, also when the
// write of an Incident stopped the reports of the first batch.
func reportAgain(ctx context.Context, s *IncidentService, incidents ...*incidentv1.Incident) error {
	if err := report(ctx, s, incidents...); err != nil {
		return err
	}

	return report(ctx, s, incidents...)
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// nodeReadCounter returns a client that counts its reads of the metadata of a Node.
func nodeReadCounter(reads *atomic.Int32) client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
		key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*metav1.PartialObjectMetadata); ok {
			reads.Add(1)
		}

		return c.Get(ctx, key, obj, opts...)
	}})
}

// beUnavailable succeeds for the gRPC error Unavailable with message in its message.
func beUnavailable(message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(codes.Unavailable)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

var _ = Describe("The writes of the incident service", func() {
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_NewFault_CreatesObjectOwnedByNode
	// The Node owns the NodeHealth object of NVSentinel. Here the Incident has the UID of the Node.
	It("creates an Incident with the UID of its Node", func(ctx SpecContext) {
		name := uniqueName("node")
		node := createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())

		incident := getIncident(ctx, name)
		Expect(incident.Spec.NodeUID).To(Equal(node.UID))
		Expect(incident.Spec.Incidents).To(HaveLen(1))
	})

	// The time of an entry gives the age of an open failure, and the time from the detection to the quarantine.
	It("sets the lastTransitionTime of an entry only when its status changes", func(ctx SpecContext) {
		name := uniqueName("transitions")
		createNode(ctx, name)
		cleanupIncident(name)

		opened := time.Date(2026, time.December, 19, 10, 0, 0, 0, time.UTC)
		fake := clocktesting.NewFakePassiveClock(opened)
		service := newService(false)
		service.clock = fake

		Expect(report(ctx, service, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(getIncident(ctx, name).Spec.Incidents).To(ConsistOf(HaveField("LastTransitionTime.Time",
			BeTemporally("==", opened))))

		// A second reason of the open failure changes no status.
		fake.SetTime(opened.Add(time.Minute))
		Expect(report(ctx, service, failure(name, "GpuXidError"))).To(Succeed())
		Expect(getIncident(ctx, name).Spec.Incidents).To(ConsistOf(HaveField("LastTransitionTime.Time",
			BeTemporally("==", opened))))

		resolved := opened.Add(2 * time.Minute)
		fake.SetTime(resolved)
		Expect(report(ctx, service, recovery(name, ""))).To(Succeed())
		Expect(getIncident(ctx, name).Spec.Incidents).To(ConsistOf(And(
			HaveField("Status", metav1.ConditionFalse), HaveField("LastTransitionTime.Time",
				BeTemporally("==", resolved)))))
	})

	It("sets the UID of the Node in an Incident that has none", func(ctx SpecContext) {
		name := uniqueName("earlier-version")
		node := createNode(ctx, name)
		cleanupIncident(name)
		Expect(env.Client.Create(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())

		Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())

		Expect(getIncident(ctx, name).Spec.NodeUID).To(Equal(node.UID))
	})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_EarlierNode_ReturnsErrEarlierNode
	// The plugin sends the batch again. The TTL controller deletes the Incident, and a later batch creates a new one.
	It("refuses with Unavailable the write to an Incident of an earlier Node with the same name", func(ctx SpecContext) {
		name := uniqueName("replaced")
		createNode(ctx, name)
		cleanupIncident(name)
		Expect(env.Client.Create(ctx, &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1alpha1.IncidentSpec{NodeUID: types.UID("uid-of-an-earlier-node")},
		})).To(Succeed())
		before := getIncident(ctx, name)

		Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).
			To(beUnavailable("belongs to an earlier Node with the same name"))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
	})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_NoNode_AcceptsAndWritesNothing
	// NVSentinel accepts the events. The incident service refuses them, so the plugin sends the batch again.
	It("refuses with Unavailable the incidents of a Node that does not exist, and creates no Incident",
		func(ctx SpecContext) {
			name := uniqueName("no-node")
			cleanupIncident(name)

			Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).
				To(beUnavailable("the Node does not exist"))
			Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))).
				To(BeTrue())
		})

	// The quarantine stage lifts the quarantine of a deleted Incident before it removes its finalizer. A failure in the
	// Incident would go with the Incident. So the plugin sends the batch again, and a batch after the delete creates a
	// new Incident.
	It("refuses with Unavailable a failure for a deleted Incident that waits for its finalizer, and accepts a recovery",
		func(ctx SpecContext) {
			name := uniqueName("deleting")
			createNode(ctx, name)
			cleanupIncident(name)
			Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())

			incident := getIncident(ctx, name)
			controllerutil.AddFinalizer(incident, v1alpha1.QuarantineFinalizer)
			Expect(env.Client.Update(ctx, incident)).To(Succeed())
			Expect(env.Client.Delete(ctx, incident)).To(Succeed())
			deleting := getIncident(ctx, name)

			for _, reason := range []string{"DeviceFellOffBus", "GpuXidError"} {
				Expect(report(ctx, newService(false), failure(name, reason))).
					To(beUnavailable("the Incident is deleted"))
			}

			Expect(report(ctx, newService(false), recovery(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleting.ResourceVersion))

			controllerutil.RemoveFinalizer(deleting, v1alpha1.QuarantineFinalizer)
			Expect(env.Client.Update(ctx, deleting)).To(Succeed())
			Eventually(ctx, func() bool {
				return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))
			}).Should(BeTrue())

			Expect(report(ctx, newService(false), failure(name, "GpuXidError"))).To(Succeed())
			Expect(getIncident(ctx, name).UID).NotTo(Equal(deleting.UID))
		})

	DescribeTable("reads no Node and writes nothing for a batch that changes nothing",
		func(ctx SpecContext, existing bool, incident func(string) *incidentv1.Incident) {
			name := uniqueName("no-change")
			cleanupIncident(name)

			var version string

			if existing {
				createNode(ctx, name)
				Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())
				version = getIncident(ctx, name).ResourceVersion
			}

			var reads atomic.Int32

			Expect(report(ctx, NewIncidentService(env.Client, nodeReadCounter(&reads), false, nil), incident(name))).
				To(Succeed())
			Expect(reads.Load()).To(BeZero())

			if existing {
				Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
			} else {
				Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))).
					To(BeTrue())
			}
		},
		Entry("the recovery of a node with no Incident and no Node", false, func(name string) *incidentv1.Incident {
			return recovery(name, "DeviceFellOffBus")
		}),
		Entry("a failure that the Incident already has", true, func(name string) *incidentv1.Incident {
			return failure(name, "DeviceFellOffBus")
		}),
	)

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_SpecChangedByOtherWriter_ReadsAgainAndWrites
	// The apiserver can run two replicas. The retry after a conflict or an AlreadyExists error keeps both writes.
	It("keeps the writes of two replicas that write one Incident at the same time", func(ctx SpecContext) {
		name := uniqueName("replicas")
		node := createNode(ctx, name)
		cleanupIncident(name)
		replicas := []*IncidentService{newService(false), newService(false)}
		reasons := []string{"DeviceFellOffBus", "GpuXidError"}
		errs := make([]error, len(replicas))

		var wg sync.WaitGroup

		for i, replica := range replicas {
			wg.Go(func() { errs[i] = report(ctx, replica, failure(name, reasons[i])) })
		}

		wg.Wait()

		Expect(errs).To(HaveEach(Succeed()))

		incident := getIncident(ctx, name)
		Expect(incident.Spec.NodeUID).To(Equal(node.UID))
		Expect(incident.Spec.Incidents).To(HaveLen(1))
		Expect(incident.Spec.Incidents[0].Impact).To(HaveLen(1))
		Expect(incident.Spec.Incidents[0].Impact[0].Reasons).To(ConsistOf(reasons))
	})
})

var _ = Describe("The node UID of an Incident", func() {
	It("can be set once, and then cannot change or go", func(ctx SpecContext) {
		name := uniqueName("immutable")
		cleanupIncident(name)
		Expect(env.Client.Create(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())

		incident := getIncident(ctx, name)
		incident.Spec.NodeUID = "uid-1"
		Expect(env.Client.Update(ctx, incident)).To(Succeed())

		for _, uid := range []types.UID{"uid-2", ""} {
			changed := getIncident(ctx, name)
			changed.Spec.NodeUID = uid

			err := env.Client.Update(ctx, changed)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
			Expect(err.Error()).To(ContainSubstring("nodeUID is immutable"))
		}

		Expect(getIncident(ctx, name).Spec.NodeUID).To(Equal(types.UID("uid-1")))
	})
})
