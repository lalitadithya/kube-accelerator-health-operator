package stage

import (
	"context"
	"time"

	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The field managers of the stages, as their controllers name them.
const (
	// quarantineStage is the field manager of the quarantine stage.
	quarantineStage = "quarantine"
	// drainStage is the field manager of the drain stage.
	drainStage = "drainer"
	// remediationStage is the field manager of the remediation stage.
	remediationStage = "remediation"
)

// newIncident returns the Incident of the node name with an open failure of the node, as the API server writes it.
func newIncident(name string) *v1alpha1.Incident {
	return &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{
			NodeMeta: &v1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")},
			Incidents: []v1alpha1.IncidentEntry{
				failure(v1alpha1.IncidentTypeNodeFailed, name, nodeFault(xidReason, reboot)),
			},
		},
	}
}

// createIncident creates the Incident of the node name with an open failure, and deletes it when the spec ends.
func createIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := newIncident(name)
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(Succeed())
	})

	return incident
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// quarantined returns the condition Quarantined of a quarantine that holds.
func quarantined(incident *v1alpha1.Incident) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded, "Quarantined")
}

var _ = Describe("The record of a stage", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_view_changed_test.go: TestNodeStoreLoop_CancelLosesToAnotherSection_RecordsAfterTheRequeue
	It("records the release of a quarantine over a record of another stage that came after the read of the pass",
		func(ctx context.Context) {
			read := createIncident(ctx, "view-changed")
			_, err := Record(ctx, env.Client, read, quarantineStage,
				&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}},
				quarantined(read))
			Expect(err).NotTo(HaveOccurred())
			read = getIncident(ctx, read.Name)

			drained := getIncident(ctx, read.Name)
			_, err = Record(ctx, env.Client, drained, drainStage,
				&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{ObservedGeneration: 1}},
				v1alpha1.StageCondition(drained, v1alpha1.ConditionDrained, metav1.ConditionFalse,
					v1alpha1.ReasonInProgress, "Draining"))
			Expect(err).NotTo(HaveOccurred())

			_, err = Record(ctx, env.Client, read, quarantineStage, &v1alpha1.IncidentStatus{},
				v1alpha1.StageCondition(read, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
					v1alpha1.ReasonUnquarantined, "The failures of the node are resolved"))
			Expect(err).NotTo(HaveOccurred())

			incident := getIncident(ctx, read.Name)
			Expect(incident.Status.Quarantine).To(BeNil())
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("Reason", v1alpha1.ReasonUnquarantined))
			Expect(incident.Status.Drain).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: 1}))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained)).To(
				HaveField("Reason", v1alpha1.ReasonInProgress))
		})

	It("keeps the empty section of a quarantine that changes nothing on the node, and removes it at the "+
		"release", func(ctx context.Context) {
		incident := createIncident(ctx, "empty-quarantine")

		_, err := Record(ctx, env.Client, incident, quarantineStage,
			&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{}},
			v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded, "Quarantined, with no change to the node"))
		Expect(err).NotTo(HaveOccurred())

		incident = getIncident(ctx, incident.Name)
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{}))

		_, err = Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{},
			v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
				v1alpha1.ReasonUnquarantined, "Released"))
		Expect(err).NotTo(HaveOccurred())
		Expect(getIncident(ctx, incident.Name).Status.Quarantine).To(BeNil())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestMergeQuarantineValidationHealthEventAnnotation_Concatenates
	It("records the tests of a remediation plan with no condition, and then with the condition of the stage",
		func(ctx context.Context) {
			incident := createIncident(ctx, "remediation-tests")
			plan := &v1alpha1.RemediationStatus{Plan: &v1alpha1.RemediationPlan{Tests: []string{"dcgm-diag-test"}},
				ObservedGeneration: 1}

			_, err := Record(ctx, env.Client, incident, remediationStage,
				&v1alpha1.IncidentStatus{Remediation: plan}, metav1.Condition{})
			Expect(err).NotTo(HaveOccurred())

			incident = getIncident(ctx, incident.Name)
			Expect(incident.Status.Remediation).To(Equal(plan))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated)).To(BeNil())

			skipped := v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
				v1alpha1.ReasonSkipped, "No entity was remediated before its failure resolved")
			_, err = Record(ctx, env.Client, incident, remediationStage,
				&v1alpha1.IncidentStatus{Remediation: incident.Status.Remediation}, skipped)
			Expect(err).NotTo(HaveOccurred())

			incident = getIncident(ctx, incident.Name)
			Expect(incident.Status.Remediation).To(Equal(plan))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated)).To(
				HaveField("Reason", v1alpha1.ReasonSkipped))
		})

	It("fails on an Incident that is gone, and creates none", func(ctx context.Context) {
		incident := createIncident(ctx, "record-gone")
		Expect(env.Client.Delete(ctx, incident)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), &v1alpha1.Incident{}))
		}).Should(BeTrue())

		_, err := Record(ctx, env.Client, incident, quarantineStage,
			&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}},
			quarantined(incident))
		Expect(err).To(HaveOccurred())
		Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident),
			&v1alpha1.Incident{}))).To(BeTrue())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NoEvidence_NeverReleases/object deleted and a new object written
	PIt("does not record a stage of an Incident in another Incident that has its name", func(ctx context.Context) {
		earlier := createIncident(ctx, "written-again")
		Expect(env.Client.Delete(ctx, earlier)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(earlier), &v1alpha1.Incident{}))
		}).Should(BeTrue())
		createIncident(ctx, earlier.Name)

		_, err := Record(ctx, env.Client, earlier, quarantineStage, &v1alpha1.IncidentStatus{},
			v1alpha1.StageCondition(earlier, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
				v1alpha1.ReasonUnquarantined, "Released"))

		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(getIncident(ctx, earlier.Name).Status.Conditions).To(BeEmpty())
	})

	It("returns a failed record at once, and the next record of the stage goes on", func(ctx context.Context) {
		incident := createIncident(ctx, "refused-record")
		allow := denyStatusUpdates(ctx, incident.Name)

		condition := v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, metav1.ConditionFalse,
			v1alpha1.ReasonInProgress, "Draining")
		_, err := Record(ctx, env.Client, incident, drainStage,
			&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{ObservedGeneration: 1}}, condition)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "error: %v", err)

		allow(ctx)
		_, err = Record(ctx, env.Client, incident, drainStage,
			&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{ObservedGeneration: 1}}, condition)
		Expect(err).NotTo(HaveOccurred())
		Expect(getIncident(ctx, incident.Name).Status.Drain).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: 1}))
	})

	It("logs the node of the nodeMeta of the Incident", func(ctx context.Context) {
		incident := createIncident(ctx, "record-log")

		var logged []string

		logger := funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{Verbosity: 2})

		_, err := Record(klog.NewContext(ctx, logger), env.Client, incident, quarantineStage,
			&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}},
			quarantined(incident))
		Expect(err).NotTo(HaveOccurred())
		Expect(logged).To(ContainElement(And(ContainSubstring(`"node"="record-log"`),
			ContainSubstring(`"stage"="quarantine"`))))
	})
})

// denyStatusUpdates makes the API server deny each status write of the Incident name, and returns the undo function.
func denyStatusUpdates(ctx context.Context, name string) (allow func(context.Context)) {
	GinkgoHelper()

	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "deny-" + name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: new(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
					ResourceNames: []string{name},
					RuleWithOperations: admissionregistrationv1.RuleWithOperations{
						Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
						Rule: admissionregistrationv1.Rule{
							APIGroups:   []string{v1alpha1.GroupVersion.Group},
							APIVersions: []string{"*"},
							Resources:   []string{"incidents/status"},
						},
					},
				}},
			},
			Validations: []admissionregistrationv1.Validation{{Expression: "false", Message: "denied by the spec",
				Reason: new(metav1.StatusReasonForbidden)}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "deny-" + name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}

	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	Expect(env.Client.Create(ctx, binding)).To(Succeed())

	probe := func(ctx context.Context) error {
		incident := getIncident(ctx, name)
		incident.Status.Conditions = append(incident.Status.Conditions, metav1.Condition{Type: "Probe",
			Status: metav1.ConditionTrue, Reason: "Probe", LastTransitionTime: metav1.Now()})

		return env.Client.Status().Update(ctx, incident, client.DryRunAll)
	}
	Eventually(probe).WithContext(ctx).WithTimeout(10 * time.Second).Should(Satisfy(apierrors.IsForbidden))

	allowed := false
	allow = func(ctx context.Context) {
		if allowed {
			return
		}

		allowed = true

		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
		Eventually(probe).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
	}
	DeferCleanup(allow)

	return allow
}
