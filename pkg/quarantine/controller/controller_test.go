package controller

import (
	"context"
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// wakeWaitLimit is the longest time from the unlock, or from the write that the cache lacked, to the cordon.
const wakeWaitLimit = 200 * time.Millisecond

// eventuallyQuarantined waits until the controller quarantines the node: the condition Quarantined and the cordon.
func eventuallyQuarantined(ctx context.Context, name string) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		incident := getIncident(ctx, name)
		g.Expect(meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(BeTrue())
		g.Expect(incident.Status.Quarantine).NotTo(BeNil())
		g.Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
	}).Should(Succeed())
}

var _ = Describe("The controller", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ColdStartRecoversMissedFatalEvent
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleNodesSimultaneous
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/quarantined node
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterCancelRecord_CleansWithoutASecondRecord
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_ReCordonBeforeTheRecord_StillCancels
	It("quarantines the node of an Incident that was open before it started, with the rules of the chart and a "+
		"circuit breaker, and a restart writes nothing more",
		func(ctx context.Context) {
			name := uniqueName("before-start")
			rule := xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))
			rule.Quarantine.Label = &incidentv1alpha1.QuarantineLabel{Key: quarantineLabelKey, Value: "nvlink"}
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("100%"))}
			createPolicies(ctx, breakerPolicy(circuitBreaker, rule))
			createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuNvlinkWatch", "gpu-0", true))
			config := configWithChartRules(ctx)

			stop := runController(config, 1)

			eventuallyQuarantined(ctx, name)
			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			Expect(node.Labels).To(HaveKeyWithValue(quarantineLabelKey, "nvlink"))
			stop()

			before := objectVersions(ctx, name)

			runController(config, 1)

			Consistently(func() string { return objectVersions(ctx, name) }).
				WithTimeout(2 * time.Second).
				Should(Equal(before))
		})

	It("quarantines the node at once when another controller unlocks the Incident, and not after RequeueDelay",
		func(ctx context.Context) {
			name := uniqueName("unlock")
			rule := xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))
			createPolicies(ctx, pipelinePolicy(uniqueName("policy"), rule))
			createNode(ctx, name)
			runController(env.Config, 1)

			holder := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
			Expect(incidentlock.TryLock(ctx, remediationStage, holder)).To(BeTrue())

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

			createIncident(ctx, name, checkEntry("GpuNvlinkWatch", "gpu-0", true))
			passesAfter(before, "the pass that the lock refuses")

			incidentlock.Unlock(holder)
			unlocked := time.Now()

			Eventually(func() bool { return getNode(ctx, name).Spec.Unschedulable }).
				WithPolling(5 * time.Millisecond).
				Should(BeTrue())
			Expect(time.Since(unlocked)).To(BeNumerically("<", wakeWaitLimit), "the wait for the cordon after the unlock")
			eventuallyQuarantined(ctx, name)
		})

	It("quarantines the node at once when the cache gets the last write that refused the pass, and not before",
		func(ctx context.Context) {
			name := uniqueName("behind")
			rule := xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))
			createPolicies(ctx, pipelinePolicy(uniqueName("policy"), rule))
			createNode(ctx, name)
			runController(env.Config, 1)

			holder := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
			Expect(incidentlock.TryLock(ctx, remediationStage, holder)).To(BeTrue())

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

			incident := createIncident(ctx, name, checkEntry("GpuNvlinkWatch", "gpu-0", true))
			refused := passesAfter(before, "the pass that the lock refuses")

			incidentlock.Record(nextWrite(incident))
			incidentlock.Unlock(holder)
			behind := passesAfter(refused, "the pass that the cache refuses")

			Consistently(func() (float64, error) { return testenv.Passes(Name) }).
				WithTimeout(150*time.Millisecond).
				Should(Equal(behind), "no pass before the cache gets the write")
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

			annotate(ctx, name)
			written := time.Now()

			Eventually(func() bool { return getNode(ctx, name).Spec.Unschedulable }).
				WithPolling(5 * time.Millisecond).
				Should(BeTrue())
			Expect(time.Since(written)).To(BeNumerically("<", wakeWaitLimit), "the wait for the cordon after the write")
			eventuallyQuarantined(ctx, name)
		})

	It("runs no pass for an update of the Node that changes only a field that the cache drops", func(ctx context.Context) {
		name := quarantinedNode(ctx)

		before, err := testenv.SettledPasses(ctx, Name)
		Expect(err).NotTo(HaveOccurred())

		node := getNode(ctx, name)
		node.Status.NodeInfo.KernelVersion = "6.8.0-" + uniqueName("kernel")
		Expect(env.Client.Status().Update(ctx, node)).To(Succeed())

		Consistently(func() (float64, error) { return testenv.Passes(Name) }).
			WithTimeout(2 * time.Second).
			Should(Equal(before))
	})

	It("runs no pass for a status write of another stage, such as the drain", func(ctx context.Context) {
		name := quarantinedNode(ctx)

		before, err := testenv.SettledPasses(ctx, Name)
		Expect(err).NotTo(HaveOccurred())

		incident := getIncident(ctx, name)
		drained := incidentv1alpha1.StageCondition(
			incident,
			incidentv1alpha1.ConditionDrained,
			metav1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
			"Drained by the spec",
		)
		drain := &incidentv1alpha1.IncidentStatus{Drain: &incidentv1alpha1.DrainStatus{
			Plan:               &incidentv1alpha1.DrainPlan{},
			ObservedGeneration: incident.Generation,
		}}
		applyStatus(ctx, name, drainStage, drain, drained)

		Consistently(func() (float64, error) { return testenv.Passes(Name) }).
			WithTimeout(2 * time.Second).
			Should(Equal(before))
	})

	DescribeTable("runs a pass for a change of each field of the Incident that the quarantine reads",
		func(ctx context.Context, change func(ctx context.Context, name string)) {
			name := quarantinedNode(ctx)

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

			change(ctx, name)

			Eventually(func() (float64, error) { return testenv.Passes(Name) }).
				Should(BeNumerically(">", before))
		},
		Entry("a new generation", func(ctx context.Context, name string) {
			setPaused(ctx, name, true)
		}),
		Entry("the delete", func(ctx context.Context, name string) {
			markDeleted(ctx, name)
		}),
		Entry("the condition Remediated", func(ctx context.Context, name string) {
			incident := getIncident(ctx, name)
			remediated := incidentv1alpha1.StageCondition(
				incident,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Remediating by the spec",
			)
			applyStatus(ctx, name, remediationStage, &incidentv1alpha1.IncidentStatus{}, remediated)
		}),
		Entry("its condition Quarantined", func(ctx context.Context, name string) {
			incident := getIncident(ctx, name)
			condition := *quarantined(ctx, name)
			condition.Message = "Changed by the spec"
			section := &incidentv1alpha1.IncidentStatus{Quarantine: incident.Status.Quarantine}
			applyStatus(ctx, name, Name, section, condition)
		}),
		Entry("its section", func(ctx context.Context, name string) {
			quarantine := getIncident(ctx, name).Status.Quarantine.DeepCopy()
			quarantine.ObservedGeneration = 0
			section := &incidentv1alpha1.IncidentStatus{Quarantine: quarantine}
			applyStatus(ctx, name, Name, section, *quarantined(ctx, name))
		}),
	)
})

// quarantinedNode runs the controller on a node with an open failure, and returns the name of the quarantined node.
func quarantinedNode(ctx context.Context) string {
	GinkgoHelper()

	name := uniqueName("inputs")
	createPolicies(ctx, pipelinePolicy(uniqueName("policy"), xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))))
	createNode(ctx, name)
	createIncident(ctx, name, checkEntry("GpuNvlinkWatch", "gpu-0", true))

	runController(env.Config, 1)
	eventuallyQuarantined(ctx, name)

	return name
}

// passesAfter waits until the controller runs a pass after its count passes, and returns the new count.
func passesAfter(passes float64, description string) float64 {
	GinkgoHelper()

	Eventually(func() (float64, error) { return testenv.Passes(Name) }).
		WithPolling(time.Millisecond).
		Should(BeNumerically(">", passes), description)

	count, err := testenv.Passes(Name)
	Expect(err).NotTo(HaveOccurred())

	return count
}

// nextWrite returns the reply of the next write of incident, which no cache has: its resourceVersion is the next one.
func nextWrite(incident *incidentv1alpha1.Incident) *unstructured.Unstructured {
	GinkgoHelper()

	version, err := strconv.ParseUint(incident.ResourceVersion, 10, 64)
	Expect(err).NotTo(HaveOccurred())

	reply := &unstructured.Unstructured{}
	reply.SetName(incident.Name)
	reply.SetResourceVersion(strconv.FormatUint(version+1, 10))

	return reply
}

// annotate writes an annotation on the Incident name, a write that changes no input of the quarantine.
func annotate(ctx context.Context, name string) {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
	patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"example.com/spec":"written"}}}`))
	Expect(env.Client.Patch(ctx, incident, patch)).To(Succeed())
}

// markDeleted deletes the Incident name while a finalizer of another owner keeps it.
func markDeleted(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, holdFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
}

// applyStatus applies section and condition to the Incident name as the field manager of the stage owner.
func applyStatus(
	ctx context.Context,
	name string,
	owner string,
	section *incidentv1alpha1.IncidentStatus,
	condition metav1.Condition,
) {
	GinkgoHelper()

	_, err := stage.Record(ctx, env.Client, getIncident(ctx, name), owner, section, condition)
	Expect(err).NotTo(HaveOccurred())
}
