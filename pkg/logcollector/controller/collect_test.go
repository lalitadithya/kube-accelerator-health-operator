package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The log collection", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestLogCollectorDisabled
	DescribeTable("records Succeeded with no pod when no rule turns it on, so that the remediation goes on",
		func(ctx SpecContext, rule v1alpha1.PipelineRule) {
			r, _ := newCollector(loadPolicies(ctx, rule), podFile)
			name := drainedNode(ctx, nodeFailure)

			Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{}))

			incident := getIncident(ctx, name)
			Expect(incident.Status.LogCollection).To(Equal(&v1alpha1.LogCollectionStatus{
				ObservedGeneration: incident.Generation}))
			Expect(logCollectedOf(incident)).To(And(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"No rule turns the log collection on"), HaveField("ObservedGeneration", incident.Generation)))
			Expect(podsOf(ctx, name)).To(BeEmpty())
		},
		Entry("no rule with a log collection section", v1alpha1.PipelineRule{Name: "remediate", Match: matchAll(),
			Remediation: &v1alpha1.RemediationSection{Enabled: true}}),
		Entry("a rule whose log collection section has enabled: false", collectRule(false)),
	)

	It("writes nothing, and makes no pod, while the drain of the generation is not done", func(ctx SpecContext) {
		r, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := uniqueName("node")
		createNode(ctx, name)
		createIncident(ctx, name, nodeFailure(name)...)
		recordDrain(ctx, name, v1alpha1.ReasonInProgress)
		before := getIncident(ctx, name)

		Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{}))

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")
		Expect(podsOf(ctx, name)).To(BeEmpty())
	})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/Successful job creation
	It("makes the pod of the failure on the node from the pod file, with the name, the namespace, the owner, the label, "+
		"the node and the deadline of the stage over the values of the file", func(ctx SpecContext) {
		r, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := drainedNode(ctx, nodeFailure)

		Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: podTimeout}))

		incident := getIncident(ctx, name)
		pod := getPod(ctx, PodName(incident.UID, v1alpha1.IncidentTypeNodeFailed))
		Expect(pod.Name).To(Equal("log-collector-" + string(incident.UID) + "-nodefailed"))
		Expect(pod.Spec.NodeName).To(Equal(name))
		Expect(pod.Spec.ActiveDeadlineSeconds).To(HaveValue(BeEquivalentTo(300)))
		Expect(pod.Labels).To(Equal(map[string]string{"app": "log-collector", v1alpha1.LogCollectorLabel: "true"}))
		Expect(pod.OwnerReferences).To(HaveExactElements(And(HaveField("Kind", "Incident"), HaveField("Name", name),
			HaveField("UID", incident.UID), HaveField("Controller", HaveValue(BeTrue())),
			HaveField("BlockOwnerDeletion", HaveValue(BeFalse())))))
		Expect(pod.Spec.Containers).To(HaveExactElements(And(HaveField("Name", "collector"),
			HaveField("Image", "busybox:1.36"))))

		Expect(incident.Status.LogCollection).To(Equal(&v1alpha1.LogCollectionStatus{
			Plan: &v1alpha1.LogCollectionPlan{Type: v1alpha1.IncidentTypeNodeFailed}, ObservedGeneration: incident.Generation}))
		Expect(logCollectedOf(incident)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Collecting the logs of the node in the pod "+pod.Name))
	})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job already exists, not completed
	It("waits until the deadline of a pod that runs, and makes a deleted pod again", func(ctx SpecContext) {
		r, clk := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := drainedNode(ctx, nodeFailure)
		mustPass(ctx, r, name)
		pod := getPod(ctx, PodName(getIncident(ctx, name).UID, v1alpha1.IncidentTypeNodeFailed))
		running := getIncident(ctx, name)

		clk.SetTime(pod.CreationTimestamp.Add(time.Minute))
		syncPod(ctx, pod.Name)

		Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: podTimeout - time.Minute}))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion), "no write")

		deletePod(ctx, pod.Name)
		syncPod(ctx, pod.Name)

		Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: podTimeout}))
		Expect(getPod(ctx, pod.Name).UID).NotTo(Equal(pod.UID))
	})

	It("records Succeeded with the cause when the API server refuses the pod of the pod file, so that the remediation "+
		"goes on", func(ctx SpecContext) {
		r, _ := newCollector(loadPolicies(ctx, collectRule(true)), refusedPodFile)
		name := drainedNode(ctx, nodeFailure)

		Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{}))

		pod := PodName(getIncident(ctx, name).UID, v1alpha1.IncidentTypeNodeFailed)
		Expect(logCollectedOf(getIncident(ctx, name))).To(And(beCondition(metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded, "The API server refused the pod "+pod+" of the log collection: "),
			HaveField("Message", ContainSubstring(`spec.containers[0].name: Invalid value: "Collector"`))))
		Expect(podsOf(ctx, name)).To(BeEmpty())
	})

	DescribeTable("records Succeeded when the pod ends or is older than its deadline, with the end in the message",
		func(ctx SpecContext, end func(context.Context, *clocktesting.FakePassiveClock, *corev1.Pod), message string) {
			r, clk := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
			name := drainedNode(ctx, nodeFailure)
			mustPass(ctx, r, name)
			pod := getPod(ctx, PodName(getIncident(ctx, name).UID, v1alpha1.IncidentTypeNodeFailed))

			end(ctx, clk, pod)
			syncPod(ctx, pod.Name)

			Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{}))
			Expect(logCollectedOf(getIncident(ctx, name))).To(beCondition(metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded, "The pod "+pod.Name+message))
		},
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job already exists and succeeded
		Entry("a pod that succeeded", func(ctx context.Context, _ *clocktesting.FakePassiveClock, pod *corev1.Pod) {
			endPod(ctx, pod.Name, corev1.PodSucceeded)
		}, " of the log collection ended with the phase Succeeded"),
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job already exists and failed
		Entry("a pod that failed", func(ctx context.Context, _ *clocktesting.FakePassiveClock, pod *corev1.Pod) {
			endPod(ctx, pod.Name, corev1.PodFailed)
		}, " of the log collection ended with the phase Failed"),
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job timed out
		Entry("a pod that never started, such as on a node that is down, after its deadline",
			func(_ context.Context, clk *clocktesting.FakePassiveClock, pod *corev1.Pod) {
				clk.SetTime(pod.CreationTimestamp.Add(podTimeout))
			}, " of the log collection timed out after 5m0s"),
	)

	It("collects the logs again for a new type of failure, such as the copy of an escalation, and not for a new "+
		"fault of the same type", func(ctx SpecContext) {
		r, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuEntry("GPU-0")}
		})
		mustPass(ctx, r, name)
		gpuPod := PodName(getIncident(ctx, name).UID, v1alpha1.IncidentTypeDeviceFailed)
		endPod(ctx, gpuPod, corev1.PodSucceeded)
		syncPod(ctx, gpuPod)
		mustPass(ctx, r, name)

		By("a new fault of the failure of the GPUs")
		setEntries(ctx, name, gpuEntry("GPU-0", "GPU-1"))
		recordDrain(ctx, name, v1alpha1.ReasonSucceeded)

		mustPass(ctx, r, name)

		incident := getIncident(ctx, name)
		Expect(logCollectedOf(incident)).To(And(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"The pod "+gpuPod+" of the log collection ended"), HaveField("ObservedGeneration", incident.Generation)))
		Expect(podsOf(ctx, name)).To(HaveLen(1))

		By("the copy of the escalation in the failure of the node")
		setEntries(ctx, name, gpuEntry("GPU-0", "GPU-1"), nodeEntry(name))
		recordDrain(ctx, name, v1alpha1.ReasonSucceeded)

		mustPass(ctx, r, name)

		nodePod := PodName(incident.UID, v1alpha1.IncidentTypeNodeFailed)
		Expect(logCollectedOf(getIncident(ctx, name))).To(beCondition(metav1.ConditionFalse,
			v1alpha1.ReasonInProgress, nodePod))
		Expect(podsOf(ctx, name)).To(ConsistOf(HaveField("Name", gpuPod), HaveField("Name", nodePod)))
	})
})

var _ = Describe("The logcollector controller in a manager", func() {
	It("makes the pod of a drained Incident, and records Succeeded when the pod ends", func(ctx SpecContext) {
		policies := loadPolicies(ctx, collectRule(true))
		name := drainedNode(ctx, nodeFailure)

		startManager(ctx, policies)

		pod := ""

		Eventually(func(g Gomega) {
			incident := getIncident(ctx, name)
			pod = PodName(incident.UID, v1alpha1.IncidentTypeNodeFailed)
			g.Expect(podsOf(ctx, name)).To(ConsistOf(HaveField("Name", pod)))
			g.Expect(logCollectedOf(incident)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress, pod))
		}).Should(Succeed())

		endPod(ctx, pod, corev1.PodSucceeded)

		Eventually(func(g Gomega) {
			g.Expect(logCollectedOf(getIncident(ctx, name))).To(beCondition(metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded, "ended with the phase Succeeded"))
		}).Should(Succeed())
	})
})
