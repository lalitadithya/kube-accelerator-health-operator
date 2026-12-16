package datastore

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of the records of the stages in the status of an Incident.

// createIncident creates an Incident with an open failure, and deletes it when the spec ends.
func createIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{{
			Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, Message: "XID 48",
		}}},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(Succeed())
	})

	return incident
}

func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

var _ = Describe("The Kubernetes store", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_view_changed_test.go: TestNodeStoreLoop_CancelLosesToAnotherSection_RecordsAfterTheRequeue
	// The quarantine stage no longer cancels a quarantine, so the spec records the release in place of the cancel.
	It("records the release of a quarantine over a record of another stage that came after the read of the pass",
		func(ctx context.Context) {
			// The record of a stage is a server-side apply of its own section, with no resourceVersion. Thus it does
			// not conflict with the record of another stage, and both stay.
			store := NewKubernetesStore(nil, env.Client)
			read := createIncident(ctx, "view-changed")
			Expect(store.RecordQuarantine(ctx, read, &v1alpha1.QuarantineStatus{Cordoned: true},
				v1alpha1.StageCondition(read, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
					v1alpha1.ReasonSucceeded, "Quarantined"))).To(Succeed())
			read = getIncident(ctx, read.Name)

			drained := getIncident(ctx, read.Name)
			Expect(store.RecordDrain(ctx, drained, &v1alpha1.DrainStatus{RuleSet: "drain/all"},
				v1alpha1.StageCondition(drained, v1alpha1.ConditionDrained, metav1.ConditionFalse,
					v1alpha1.ReasonInProgress, "Draining"))).To(Succeed())

			Expect(store.RecordQuarantine(ctx, read, nil, v1alpha1.StageCondition(read, v1alpha1.ConditionQuarantined,
				metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, "The failures of the node are resolved"))).
				To(Succeed())

			incident := getIncident(ctx, read.Name)
			Expect(incident.Status.Quarantine).To(BeNil())
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("Reason", v1alpha1.ReasonUnquarantined))
			Expect(incident.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained)).To(
				HaveField("Reason", v1alpha1.ReasonInProgress))
		})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestMergeQuarantineValidationHealthEventAnnotation_Concatenates
	It("records the tests of a revalidation with no condition, and then with the condition of the stage",
		func(ctx context.Context) {
			store := NewKubernetesStore(nil, env.Client)
			incident := createIncident(ctx, "revalidation-tests")

			Expect(store.RecordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{Tests: []string{"dcgm-diag-test"}},
				metav1.Condition{})).To(Succeed())

			incident = getIncident(ctx, incident.Name)
			Expect(incident.Status.Revalidation).To(Equal(&v1alpha1.RevalidationStatus{Tests: []string{"dcgm-diag-test"}}))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)).To(BeNil())

			stopped := v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, metav1.ConditionFalse,
				v1alpha1.ReasonStopped, "The drain of the node did not complete: it gets no validation")
			Expect(store.RecordRevalidation(ctx, incident, incident.Status.Revalidation, stopped)).To(Succeed())

			incident = getIncident(ctx, incident.Name)
			Expect(incident.Status.Revalidation).To(Equal(&v1alpha1.RevalidationStatus{Tests: []string{"dcgm-diag-test"}}))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)).To(
				HaveField("Reason", v1alpha1.ReasonStopped))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NoEvidence_NeverReleases/object deleted and a new object written
	// BUG: RecordQuarantine says that the UID of its apply makes it fail on another object with the same name. The API
	// server does not check the UID of a server-side apply of the status. Thus the record for a deleted Incident goes
	// to the new Incident with its name. Needed: a UID check that the API server does, such as a JSON patch with a
	// test of /metadata/uid.
	PIt("does not record a stage of an Incident in another Incident that has its name", func(ctx context.Context) {
		store := NewKubernetesStore(nil, env.Client)
		earlier := createIncident(ctx, "written-again")
		Expect(env.Client.Delete(ctx, earlier)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(earlier), &v1alpha1.Incident{}))
		}).Should(BeTrue())
		createIncident(ctx, earlier.Name)

		err := store.RecordQuarantine(ctx, earlier, nil, v1alpha1.StageCondition(earlier,
			v1alpha1.ConditionQuarantined, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, "Released"))

		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(getIncident(ctx, earlier.Name).Status.Conditions).To(BeEmpty())
	})
})
