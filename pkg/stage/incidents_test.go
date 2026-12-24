package stage

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The field managers of the stages, as their controllers name them.
const (
	// quarantineStage is the field manager of the quarantine stage.
	quarantineStage = "quarantine"
	// drainStage is the field manager of the drain stage.
	drainStage = "drainer"
)

// newIncident returns the Incident of the node name with an open entry of the node, as the API server writes it.
func newIncident(name string) *incidentv1alpha1.Incident {
	return &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.IncidentSpec{
			NodeMeta: &incidentv1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")},
			Incidents: []incidentv1alpha1.IncidentEntry{{
				Type:     incidentv1alpha1.IncidentTypeNodeFailed,
				Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: name},
				Impact: []incidentv1alpha1.Impact{{
					Reason:         "GpuXidError",
					Agent:          "monitors/gpu-monitor",
					RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
				}},
			}},
		},
	}
}

// createIncident creates the Incident of the node name with an open entry, and deletes it when the spec ends.
func createIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := newIncident(name)
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		created := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, created))).To(Succeed())
	})

	return incident
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// quarantined returns the condition Quarantined of a quarantine that holds.
func quarantined(incident *incidentv1alpha1.Incident) metav1.Condition {
	return incidentv1alpha1.StageCondition(
		incident,
		incidentv1alpha1.ConditionQuarantined,
		metav1.ConditionTrue,
		incidentv1alpha1.ReasonSucceeded,
		"Quarantined",
	)
}

var _ = Describe("The record of a stage", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_view_changed_test.go: TestNodeStoreLoop_CancelLosesToAnotherSection_RecordsAfterTheRequeue
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_WriteLosesToAnotherSection_RecordsAfterTheRequeue
	It("records the release of a quarantine over a record of another stage that came after the read of the pass",
		func(ctx context.Context) {
			read := createIncident(ctx, "view-changed")
			_, err := Record(
				ctx,
				env.Client,
				read,
				quarantineStage,
				&incidentv1alpha1.IncidentStatus{Quarantine: &incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1}},
				quarantined(read),
			)
			Expect(err).NotTo(HaveOccurred())

			read = getIncident(ctx, read.Name)

			drained := getIncident(ctx, read.Name)
			_, err = Record(
				ctx,
				env.Client,
				drained,
				drainStage,
				&incidentv1alpha1.IncidentStatus{Drain: &incidentv1alpha1.DrainStatus{ObservedGeneration: 1}},
				incidentv1alpha1.StageCondition(
					drained,
					incidentv1alpha1.ConditionDrained,
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Draining",
				),
			)
			Expect(err).NotTo(HaveOccurred())

			_, err = Record(
				ctx,
				env.Client,
				read,
				quarantineStage,
				&incidentv1alpha1.IncidentStatus{},
				incidentv1alpha1.StageCondition(
					read,
					incidentv1alpha1.ConditionQuarantined,
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonUnquarantined,
					"The entries of the node are resolved",
				),
			)
			Expect(err).NotTo(HaveOccurred())

			incident := getIncident(ctx, read.Name)
			Expect(incident.Status.Quarantine).To(BeNil())
			Expect(meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(
				HaveField("Reason", incidentv1alpha1.ReasonUnquarantined),
			)
			Expect(incident.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{ObservedGeneration: 1}))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionDrained)).To(
				HaveField("Reason", incidentv1alpha1.ReasonInProgress),
			)
		})

	It("fails on an Incident that is gone, and creates none", func(ctx context.Context) {
		incident := createIncident(ctx, "record-gone")
		Expect(env.Client.Delete(ctx, incident)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), &incidentv1alpha1.Incident{}))
		}).Should(BeTrue())

		_, err := Record(
			ctx,
			env.Client,
			incident,
			quarantineStage,
			&incidentv1alpha1.IncidentStatus{Quarantine: &incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1}},
			quarantined(incident),
		)
		Expect(err).To(HaveOccurred())
		Expect(apierrors.IsNotFound(env.Client.Get(
			ctx,
			client.ObjectKeyFromObject(incident),
			&incidentv1alpha1.Incident{},
		))).To(BeTrue())
	})
})
