package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	logcollectorpod "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/pod"
)

var _ = Describe("The log collection", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestLogCollectorDisabled
	It("records Succeeded with no pod when no rule turns it on, so that the remediation goes on",
		func(ctx SpecContext) {
			rule := incidentv1alpha1.PipelineRule{
				Name:        "remediate",
				Match:       matchAll(),
				Remediation: &incidentv1alpha1.RemediationPolicy{Enabled: true},
			}
			reconciler, _ := newCollector(loadPolicies(ctx, rule), podFile)
			name := drainedNode(ctx, nodeEntries)

			Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			incident := getIncident(ctx, name)
			Expect(incident.Status.LogCollection).To(BeNil(), "no rule on stores no status")
			Expect(logCollectedOf(incident)).To(And(
				beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "No rule turns the log collection on"),
				HaveField("ObservedGeneration", incident.Generation),
			))
			Expect(podsOf(ctx, name)).To(BeEmpty())
		})

	It("writes nothing, and makes no pod, while the drain of the generation is not done", func(ctx SpecContext) {
		reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := uniqueName("node")
		createNode(ctx, name)
		createIncident(ctx, name, nodeEntries(name)...)
		recordDrain(ctx, name, incidentv1alpha1.ReasonInProgress)
		before := getIncident(ctx, name)

		Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")
		Expect(podsOf(ctx, name)).To(BeEmpty())
	})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/Successful job creation
	It("makes the pod of the entry on the node from the pod file, with the name, the namespace, the owner, the label, "+
		"the node and the deadline of the stage over the values of the file",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, collectRule(true))
			reconciler, _ := newCollector(policies, podFile)
			name := drainedNode(ctx, nodeEntries)

			Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: logcollectorpod.Timeout}))

			incident := getIncident(ctx, name)
			pod := getPod(ctx, logcollectorpod.Name(incident.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1))
			Expect(pod.Name).To(Equal("log-collector-" + string(incident.UID) + "-nodefailed-1"))
			Expect(pod.Spec.NodeName).To(Equal(name))
			Expect(pod.Spec.ActiveDeadlineSeconds).To(HaveValue(BeEquivalentTo(300)))
			Expect(pod.Labels).To(Equal(map[string]string{"app": "log-collector", incidentv1alpha1.LogCollectorLabel: "true"}))
			Expect(pod.OwnerReferences).To(HaveExactElements(And(
				HaveField("Kind", incidentv1alpha1.IncidentKind),
				HaveField("Name", name),
				HaveField("UID", incident.UID),
				HaveField("Controller", HaveValue(BeTrue())),
				HaveField("BlockOwnerDeletion", HaveValue(BeFalse())),
			)))
			Expect(pod.Spec.Containers).To(HaveExactElements(And(
				HaveField("Name", "collector"),
				HaveField("Image", "busybox:1.36"),
			)))
		})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job already exists and succeeded
	It("writes the plan and InProgress at the start, nothing while its pod runs, and Succeeded at the end",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, collectRule(true))
			reconciler, _ := newCollector(policies, podFile)
			name := drainedNode(ctx, nodeEntries)

			mustReconcile(ctx, reconciler, name)

			started := getIncident(ctx, name)
			podName := logcollectorpod.Name(started.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
			status := &incidentv1alpha1.LogCollectionStatus{
				Plan: &incidentv1alpha1.LogCollectionPlan{
					Type:     incidentv1alpha1.IncidentTypeNodeFailed,
					Revision: 1,
				},
				Rule: "logs",
			}
			Expect(started.Status.LogCollection).To(Equal(status), "the start writes the plan")
			Expect(logCollectedOf(started)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Collecting the logs of the node in the pod "+podName,
			))

			mustReconcile(ctx, reconciler, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(started.ResourceVersion), "no write while the pod runs")

			endPod(ctx, podName, corev1.PodSucceeded)
			syncPod(ctx, podName)
			mustReconcile(ctx, reconciler, name)

			incident := getIncident(ctx, name)
			Expect(incident.Status.LogCollection).To(Equal(status))
			Expect(logCollectedOf(incident)).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"The pod "+podName+" of the log collection ended with the phase Succeeded",
			))
		})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job already exists, not completed
	It("waits until the deadline of a pod that runs, and makes a deleted pod again", func(ctx SpecContext) {
		reconciler, fakeClock := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := drainedNode(ctx, nodeEntries)
		mustReconcile(ctx, reconciler, name)
		pod := getPod(ctx, logcollectorpod.Name(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1))
		running := getIncident(ctx, name)

		fakeClock.SetTime(pod.CreationTimestamp.Add(time.Minute))
		syncPod(ctx, pod.Name)

		Expect(mustReconcile(ctx, reconciler, name)).
			To(Equal(reconcile.Result{RequeueAfter: logcollectorpod.Timeout - time.Minute}))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion), "no write")

		deletePod(ctx, pod.Name)
		syncPod(ctx, pod.Name)

		Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: logcollectorpod.Timeout}))
		Expect(getPod(ctx, pod.Name).UID).NotTo(Equal(pod.UID))
	})

	It("waits with no error for its pod when the pod exists, and the cache does not have it yet", func(ctx SpecContext) {
		reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := drainedNode(ctx, nodeEntries)
		podName := logcollectorpod.Name(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
		createUncachedPod(ctx, name, podName)

		Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
		Expect(logCollectedOf(getIncident(ctx, name))).To(And(
			beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, collectingMessage+podName),
			HaveField("Message", Equal(collectingMessage+podName)),
		))
	})

	It("records Succeeded with the cause when the API server refuses the pod of the pod file, so that the remediation "+
		"goes on",
		func(ctx SpecContext) {
			reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), refusedPodFile)
			name := drainedNode(ctx, nodeEntries)

			Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			podName := logcollectorpod.Name(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
			Expect(logCollectedOf(getIncident(ctx, name))).To(And(
				beCondition(
					metav1.ConditionTrue,
					incidentv1alpha1.ReasonSucceeded,
					"The API server refused the pod "+podName+" of the log collection: ",
				),
				HaveField("Message", ContainSubstring("no PriorityClass with name absent-priority-class was found")),
			))
			Expect(podsOf(ctx, name)).To(BeEmpty())
		})

	It("shows a create error that is not a refusal in LogCollected while it tries again, and makes the pod later",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, collectRule(true))
			name := drainedNode(ctx, nodeEntries)

			cachedClient, err := client.NewWithWatch(controllerConfig, client.Options{
				Scheme: env.Scheme,
				Cache:  &client.CacheOptions{Reader: suiteCache},
			})
			Expect(err).NotTo(HaveOccurred())

			busy := true
			intercepted := interceptor.NewClient(cachedClient, interceptor.Funcs{
				Create: func(
					ctx context.Context,
					wrapped client.WithWatch,
					obj client.Object,
					opts ...client.CreateOption,
				) error {
					isPod := obj.GetObjectKind().GroupVersionKind().Kind == "Pod"
					if isPod && busy {
						return apierrors.NewServiceUnavailable("the API server is busy")
					}

					return wrapped.Create(ctx, obj, opts...)
				},
			})
			reconciler := NewReconciler(intercepted, policies, loadPodFile(podFile), namespace, clock.RealClock{})
			podName := logcollectorpod.Name(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)

			_, err = reconcileOnce(ctx, reconciler, name)
			Expect(err).To(MatchError(ContainSubstring("the API server is busy")), "the reconcile tries again")
			Expect(logCollectedOf(getIncident(ctx, name))).To(And(
				beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Collecting the logs of the node in the pod "+podName+": failed to create the pod "+podName,
				),
				HaveField("Message", ContainSubstring("the API server is busy")),
			), "the condition names the cause while the remediation waits")

			busy = false

			mustReconcile(ctx, reconciler, name)
			Expect(logCollectedOf(getIncident(ctx, name))).To(HaveField(
				"Message",
				Equal("Collecting the logs of the node in the pod "+podName),
			))
			Expect(podsOf(ctx, name)).To(HaveLen(1))
		})

	It("shows a plan error in LogCollected, makes no pod, and writes nothing for the same error again",
		func(ctx SpecContext) {
			rule := collectRule(true)
			rule.Match = incidentv1alpha1.Match{
				All: []incidentv1alpha1.Rule{{
					Kind:       incidentv1alpha1.RuleKindNode,
					Expression: `node.metadata.labels["pool"] == "gpu"`,
				}},
			}
			reconciler, _ := newCollector(loadPolicies(ctx, rule), podFile)
			name := drainedNode(ctx, nodeEntries)

			_, err := reconcileOnce(ctx, reconciler, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the log collection")))

			failed := getIncident(ctx, name)
			Expect(logCollectedOf(failed)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Cannot plan the log collection: ",
			))
			Expect(failed.Status.LogCollection).To(BeNil(), "no plan")
			Expect(podsOf(ctx, name)).To(BeEmpty())

			_, err = reconcileOnce(ctx, reconciler, name)
			Expect(err).To(HaveOccurred())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(failed.ResourceVersion), "the same error writes nothing")
		})

	It("keeps LogCollected at the generation of its stored plan after a plan error of a new generation",
		func(ctx SpecContext) {
			reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
			name := drainedNode(ctx, nodeEntries)
			mustReconcile(ctx, reconciler, name)
			started := getIncident(ctx, name)

			entry := nodeEntry(name)
			entry.Impact[0].Revision = 2
			setEntries(ctx, name, entry)
			recordDrain(ctx, name, incidentv1alpha1.ReasonSucceeded)
			deleteNode(ctx, name)

			_, err := reconcileOnce(ctx, reconciler, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the log collection")))

			failed := getIncident(ctx, name)
			Expect(failed.Generation).To(BeNumerically(">", started.Generation))
			Expect(logCollectedOf(failed)).To(And(
				beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "Cannot plan the log collection: "),
				HaveField("ObservedGeneration", started.Generation),
			), "the condition keeps the generation of the stored plan")
			Expect(failed.Status.LogCollection).To(Equal(started.Status.LogCollection), "the plan stays")
		})

	DescribeTable("records Succeeded when the pod ends or is older than its deadline, with the end in the message",
		func(ctx SpecContext, end func(context.Context, *testingclock.FakePassiveClock, *corev1.Pod), message string) {
			reconciler, fakeClock := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
			name := drainedNode(ctx, nodeEntries)
			mustReconcile(ctx, reconciler, name)
			pod := getPod(ctx, logcollectorpod.Name(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1))

			end(ctx, fakeClock, pod)
			syncPod(ctx, pod.Name)

			Expect(mustReconcile(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
			Expect(logCollectedOf(getIncident(ctx, name))).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"The pod "+pod.Name+message,
			))
		},
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job already exists and failed
		Entry(
			"a pod that failed",
			func(ctx context.Context, _ *testingclock.FakePassiveClock, pod *corev1.Pod) {
				endPod(ctx, pod.Name, corev1.PodFailed)
			},
			" of the log collection ended with the phase Failed",
		),
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job timed out
		Entry(
			"a pod that never started, such as on a node that is down, after its deadline",
			func(_ context.Context, fakeClock *testingclock.FakePassiveClock, pod *corev1.Pod) {
				fakeClock.SetTime(pod.CreationTimestamp.Add(logcollectorpod.Timeout))
			},
			" of the log collection timed out after 5m0s",
		),
	)

	It("collects the logs again for a new revision of the entry, such as a repeated failure, and for a new entry "+
		"type, such as the copy of an escalation",
		func(ctx SpecContext) {
			reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				return []incidentv1alpha1.IncidentEntry{gpuEntry("GPU-0")}
			})
			mustReconcile(ctx, reconciler, name)
			uid := getIncident(ctx, name).UID
			firstPodName := logcollectorpod.Name(uid, incidentv1alpha1.IncidentTypeDeviceFailed, 1)
			endPod(ctx, firstPodName, corev1.PodSucceeded)
			syncPod(ctx, firstPodName)
			mustReconcile(ctx, reconciler, name)

			By("the failure of the GPU ends, and the GPU fails again")
			repeated := gpuEntry("GPU-0")
			repeated.Impact[0].Revision = 2
			setEntries(ctx, name, repeated)
			recordDrain(ctx, name, incidentv1alpha1.ReasonSucceeded)

			mustReconcile(ctx, reconciler, name)

			repeatPodName := logcollectorpod.Name(uid, incidentv1alpha1.IncidentTypeDeviceFailed, 2)
			Expect(podsOf(ctx, name)).To(ConsistOf(HaveField("Name", firstPodName), HaveField("Name", repeatPodName)))

			By("the copy of the escalation in the entry of the node")
			setEntries(ctx, name, repeated, nodeEntry(name))
			recordDrain(ctx, name, incidentv1alpha1.ReasonSucceeded)

			mustReconcile(ctx, reconciler, name)

			nodePodName := logcollectorpod.Name(uid, incidentv1alpha1.IncidentTypeNodeFailed, 1)
			Expect(podsOf(ctx, name)).To(ConsistOf(
				HaveField("Name", firstPodName),
				HaveField("Name", repeatPodName),
				HaveField("Name", nodePodName),
			))
		})
})

var _ = Describe("The logcollector controller in a manager", func() {
	It("makes the pod when Drained is Succeeded, and records Succeeded when the pod ends", func(ctx SpecContext) {
		policies := loadPolicies(ctx, collectRule(true))
		name := uniqueName("node")
		createNode(ctx, name)
		createIncident(ctx, name, nodeEntries(name)...)
		recordDrain(ctx, name, incidentv1alpha1.ReasonInProgress)

		startManager(ctx, policies)

		Consistently(func() []corev1.Pod { return podsOf(ctx, name) }).
			WithTimeout(time.Second).
			Should(BeEmpty(), "the drain of the generation runs")

		recordDrain(ctx, name, incidentv1alpha1.ReasonSucceeded)

		podName := ""

		Eventually(func(g Gomega) {
			incident := getIncident(ctx, name)
			podName = logcollectorpod.Name(incident.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
			g.Expect(podsOf(ctx, name)).To(ConsistOf(HaveField("Name", podName)))
		}).Should(Succeed())

		endPod(ctx, podName, corev1.PodSucceeded)

		Eventually(func(g Gomega) {
			g.Expect(logCollectedOf(getIncident(ctx, name))).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"ended with the phase Succeeded",
			))
		}).Should(Succeed())
	})
})
