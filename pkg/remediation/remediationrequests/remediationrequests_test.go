package remediationrequests

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// blindToRequests returns a client whose reads come from a cache that never has a RemediationRequest, as a lag.
func blindToRequests() client.Client {
	blind, err := cache.New(env.Config, cache.Options{Scheme: env.Scheme, ByObject: map[client.Object]cache.ByObject{
		&v1alpha1.RemediationRequest{}: {Label: labels.SelectorFromSet(labels.Set{"example.com/never": "set"})},
	}})
	Expect(err).NotTo(HaveOccurred())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(blind.Start(ctx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})

	Expect(blind.WaitForCacheSync(ctx)).To(BeTrue())

	c, err := client.New(env.Config, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: blind}})
	Expect(err).NotTo(HaveOccurred())

	return c
}

var _ = Describe("The state of a RemediationRequest", func() {
	DescribeTable("follows the condition Succeeded that the remediation plugin sets",
		func(ctx SpecContext, conditions []metav1.Condition, want CRState, decidedBy string) {
			incident := createIncident(ctx, uniqueName("node"))
			name := requestName(incident.Name)

			createRequest(ctx, name, incident.Name, incident)
			if len(conditions) > 0 {
				report(ctx, name, conditions...)
			}

			request := &v1alpha1.RemediationRequest{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, request)).To(Succeed())

			state, condition := State(request)
			Expect(state).To(Equal(want))

			if decidedBy == "" {
				Expect(condition).To(BeNil())
			} else {
				Expect(condition).To(HaveField("Type", decidedBy))
			}
		},
		// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/no status returns skip - in progress
		Entry("no status: in progress", nil, CRStateInProgress, ""),
		// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition true returns allow create - success
		Entry("Succeeded True: succeeded",
			[]metav1.Condition{condition(v1alpha1.ConditionSucceeded, metav1.ConditionTrue, "Rebooted", "done")},
			CRStateSucceeded, v1alpha1.ConditionSucceeded),
		// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition false returns allow create - failed
		Entry("Succeeded False: failed",
			[]metav1.Condition{condition(v1alpha1.ConditionSucceeded, metav1.ConditionFalse, "Failed", "BMC error")},
			CRStateFailed, v1alpha1.ConditionSucceeded),
		// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition unknown returns skip - in progress
		Entry("Succeeded Unknown: in progress",
			[]metav1.Condition{condition(v1alpha1.ConditionSucceeded, metav1.ConditionUnknown, "Rebooting", "")},
			CRStateInProgress, ""),
		// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition not found returns skip - in progress
		Entry("no condition Succeeded: in progress",
			[]metav1.Condition{condition(v1alpha1.ConditionAccepted, metav1.ConditionTrue, "Accepted", "")},
			CRStateInProgress, ""),
	)
})

var _ = Describe("The create of a RemediationRequest", func() {
	var incident *v1alpha1.Incident

	BeforeEach(func(ctx SpecContext) {
		incident = createIncident(ctx, uniqueName("node"))
	})

	DescribeTable("creates the request of the action on the target, which the Incident controls",
		func(ctx SpecContext, target func(node string) v1alpha1.EntitySelector, action string,
			parameters map[string]string) {
			request, err := newClient().Create(ctx, incident, requestName(incident.Name), target(incident.Name), action,
				parameters)
			Expect(err).NotTo(HaveOccurred())

			created := &v1alpha1.RemediationRequest{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: requestName(incident.Name)}, created)).To(Succeed())
			Expect(created.Spec).To(Equal(v1alpha1.RemediationRequestSpec{
				ImpactSelector: target(incident.Name),
				RecoveryAction: action,
				Parameters:     parameters,
			}))
			Expect(metav1.IsControlledBy(created, incident)).To(BeTrue())
			Expect(created.OwnerReferences[0].BlockOwnerDeletion).To(Equal(ptr.To(false)),
				"the request does not block the deletion of the Incident")
			Expect(request.CreationTimestamp).To(Equal(created.CreationTimestamp))
		},
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateRebootNodeResource/Successful rebootnode creation
		Entry("a reboot of the node", nodeSelector, "REBOOT", nil),
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_NewCRCarriesEquivalenceGroupMarker
		Entry("a reset of a GPU, with the parameters of the rule", func(string) v1alpha1.EntitySelector {
			return v1alpha1.EntitySelector{Kind: "GPU", Match: "GPU-b"}
		}, "COMPONENT_RESET", map[string]string{"timeout": "10m"}),
	)

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRWithSameName_ReusedOnlyForSameTarget/exact match
	It("reuses the request of the target with its name that the Incident controls", func(ctx SpecContext) {
		existing := createRequest(ctx, requestName(incident.Name), incident.Name, incident)

		request, err := newClient().Create(ctx, incident, requestName(incident.Name), nodeSelector(incident.Name),
			"REBOOT", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(request.UID).To(Equal(existing.UID))
		Expect(request.CreationTimestamp).To(Equal(existing.CreationTimestamp))
	})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRWithSameName_ReusedOnlyForSameTarget/selected UUID only in an unrelated field
	It("does not reuse the request with its name that the Incident controls for another target", func(ctx SpecContext) {
		existing := createRequest(ctx, requestName(incident.Name), incident.Name, incident)

		_, err := newClient().Create(ctx, incident, requestName(incident.Name),
			v1alpha1.EntitySelector{Kind: "GPU", Match: "GPU-a"}, "COMPONENT_RESET", nil)
		Expect(kubeclient.IsCollision(err)).To(BeTrue())

		kept := &v1alpha1.RemediationRequest{}
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(existing), kept)).To(Succeed())
		Expect(kept.Spec).To(Equal(existing.Spec))
	})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRWithSameName_ReusedOnlyForSameTarget/marker for another group
	It("does not take the name of a request that another object controls", func(ctx SpecContext) {
		existing := createRequest(ctx, requestName(incident.Name), incident.Name, nil)

		_, err := newClient().Create(ctx, incident, requestName(incident.Name), nodeSelector(incident.Name),
			"REBOOT", nil)
		Expect(kubeclient.IsCollision(err)).To(BeTrue())
		Expect(err).To(MatchError(kubeclient.ErrOwnerMismatch))

		kept := &v1alpha1.RemediationRequest{}
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(existing), kept)).To(Succeed())
		Expect(kept.OwnerReferences).To(BeEmpty())
		Expect(kept.UID).To(Equal(existing.UID))
	})

	DescribeTable("reports a collision when it cannot verify the request that holds the name",
		func(ctx SpecContext, reader func() client.Client) {
			createRequest(ctx, requestName(incident.Name), incident.Name, incident)

			_, err := NewClient(reader(), env.Scheme).Create(ctx, incident, requestName(incident.Name),
				nodeSelector(incident.Name), "REBOOT", nil)
			Expect(kubeclient.IsCollision(err)).To(BeTrue())
			Expect(err).To(MatchError(kubeclient.ErrUnverified))
		},
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_UnverifiedCollision/read fails
		Entry("its read fails", func() client.Client { return forbiddenClient() }),
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_UnverifiedCollision/deleted again before the second read
		PEntry("it is gone at each read", func() client.Client { return blindToRequests() }),
	)

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_UnverifiedCollision/deleted between create and read, created on retry
	PIt("creates the request when the request that held the name is deleted before it is read", func(ctx SpecContext) {
		createRequest(ctx, requestName(incident.Name), incident.Name, nil)

		request, err := newClient().Create(ctx, incident, requestName(incident.Name), nodeSelector(incident.Name),
			"REBOOT", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleEvent/Failed RESTART_VM action
	It("returns another error of the create as an error that is not a collision", func(ctx SpecContext) {
		_, err := newClient().Create(ctx, incident, requestName(incident.Name), nodeSelector(incident.Name), "", nil)
		Expect(apierrors.IsInvalid(err)).To(BeTrue())
		Expect(kubeclient.IsCollision(err)).To(BeFalse())
		Expect(exists(ctx, requestName(incident.Name))).To(BeFalse())
	})
})
