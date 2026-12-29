package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

var _ = Describe("The log collection", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestLogCollectorDisabled
	DescribeTable("records Succeeded with no pod when no rule turns it on, so that the remediation goes on",
		func(ctx SpecContext, rule incidentv1alpha1.PipelineRule) {
			reconciler, _ := newCollector(loadPolicies(ctx, rule), podFile)
			name := drainedNode(ctx, nodeEntries)

			Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			incident := getIncident(ctx, name)
			Expect(incident.Status.LogCollection).To(Equal(
				&incidentv1alpha1.LogCollectionStatus{ObservedGeneration: incident.Generation},
			))
			Expect(logCollectedOf(incident)).To(And(
				beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "No rule turns the log collection on"),
				HaveField("ObservedGeneration", incident.Generation),
			))
			Expect(podsOf(ctx, name)).To(BeEmpty())
		},
		Entry("no rule with a log collection section", incidentv1alpha1.PipelineRule{
			Name:        "remediate",
			Match:       matchAll(),
			Remediation: &incidentv1alpha1.RemediationSection{Enabled: true},
		}),
		Entry("a rule whose log collection section has enabled: false", collectRule(false)),
	)

	It("writes nothing, and makes no pod, while the drain of the generation is not done", func(ctx SpecContext) {
		reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
		name := uniqueName("node")
		createNode(ctx, name)
		createIncident(ctx, name, nodeEntries(name)...)
		recordDrain(ctx, name, incidentv1alpha1.ReasonInProgress)
		before := getIncident(ctx, name)

		Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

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

			Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: podTimeout}))

			incident := getIncident(ctx, name)
			pod := getPod(ctx, PodName(incident.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1))
			Expect(pod.Name).To(Equal("log-collector-" + string(incident.UID) + "-nodefailed-1"))
			Expect(pod.Spec.NodeName).To(Equal(name))
			Expect(pod.Spec.ActiveDeadlineSeconds).To(HaveValue(BeEquivalentTo(300)))
			Expect(pod.Labels).To(Equal(map[string]string{"app": "log-collector", incidentv1alpha1.LogCollectorLabel: "true"}))
			Expect(pod.OwnerReferences).To(HaveExactElements(And(
				HaveField("Kind", "Incident"),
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

	It("writes the Incident once: nothing while its pod runs, and the plan and Succeeded at the end",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, collectRule(true))
			reconciler, _ := newCollector(policies, podFile)
			name := drainedNode(ctx, nodeEntries)
			drained := getIncident(ctx, name)

			mustPass(ctx, reconciler, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(drained.ResourceVersion), "no write at the start")

			podName := PodName(drained.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
			endPod(ctx, podName, corev1.PodSucceeded)
			syncPod(ctx, podName)
			mustPass(ctx, reconciler, name)

			incident := getIncident(ctx, name)
			Expect(incident.Status.LogCollection).To(Equal(&incidentv1alpha1.LogCollectionStatus{
				Plan: &incidentv1alpha1.LogCollectionPlan{
					Type:       incidentv1alpha1.IncidentTypeNodeFailed,
					Occurrence: 1,
				},
				ObservedGeneration: incident.Generation,
				Policy:             policies.Items()[0].Name,
			}))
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
		mustPass(ctx, reconciler, name)
		pod := getPod(ctx, PodName(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1))
		running := getIncident(ctx, name)

		fakeClock.SetTime(pod.CreationTimestamp.Add(time.Minute))
		syncPod(ctx, pod.Name)

		Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: podTimeout - time.Minute}))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion), "no write")

		deletePod(ctx, pod.Name)
		syncPod(ctx, pod.Name)

		Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: podTimeout}))
		Expect(getPod(ctx, pod.Name).UID).NotTo(Equal(pod.UID))
	})

	It("records Succeeded with the cause when the API server refuses the pod of the pod file, so that the remediation "+
		"goes on",
		func(ctx SpecContext) {
			reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), refusedPodFile)
			name := drainedNode(ctx, nodeEntries)

			Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))

			podName := PodName(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
			Expect(logCollectedOf(getIncident(ctx, name))).To(And(
				beCondition(
					metav1.ConditionTrue,
					incidentv1alpha1.ReasonSucceeded,
					"The API server refused the pod "+podName+" of the log collection: ",
				),
				HaveField("Message", ContainSubstring(`spec.containers[0].name: Invalid value: "Collector"`)),
			))
			Expect(podsOf(ctx, name)).To(BeEmpty())
		})

	It("shows a create error that is not a refusal in LogCollected while it tries again, and makes the pod later",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, collectRule(true))
			name := drainedNode(ctx, nodeEntries)

			cachedClient, err := client.NewWithWatch(env.Config, client.Options{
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
			podName := PodName(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)

			_, err = pass(ctx, reconciler, name)
			Expect(err).To(MatchError(ContainSubstring("the API server is busy")), "the pass tries again")
			Expect(logCollectedOf(getIncident(ctx, name))).To(And(
				beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Collecting the logs of the node in the pod "+podName+": failed to create the pod "+podName,
				),
				HaveField("Message", ContainSubstring("the API server is busy")),
			), "the condition names the cause while the remediation waits")

			busy = false

			mustPass(ctx, reconciler, name)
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

			_, err := pass(ctx, reconciler, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the log collection")))

			failed := getIncident(ctx, name)
			Expect(logCollectedOf(failed)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Cannot plan the log collection: ",
			))
			Expect(failed.Status.LogCollection).To(BeNil(), "no plan")
			Expect(podsOf(ctx, name)).To(BeEmpty())

			_, err = pass(ctx, reconciler, name)
			Expect(err).To(HaveOccurred())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(failed.ResourceVersion), "the same error writes nothing")
		})

	It("takes its own pod after a create race: the cache gets the pod of an earlier pass only after the create fails",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, collectRule(true))
			reconciler, _ := newCollector(policies, podFile)
			name := drainedNode(ctx, nodeEntries)
			podName := PodName(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)

			mustPass(ctx, reconciler, name)
			syncPod(ctx, podName)
			before := getIncident(ctx, name)

			cachedClient, err := client.NewWithWatch(env.Config, client.Options{
				Scheme: env.Scheme,
				Cache:  &client.CacheOptions{Reader: suiteCache},
			})
			Expect(err).NotTo(HaveOccurred())

			cacheMisses := 2
			lateCache := interceptor.NewClient(cachedClient, interceptor.Funcs{
				Get: func(
					ctx context.Context,
					wrapped client.WithWatch,
					key client.ObjectKey,
					obj client.Object,
					opts ...client.GetOption,
				) error {
					_, isPod := obj.(*corev1.Pod)
					missedPod := isPod && key.Name == podName && cacheMisses > 0
					if missedPod {
						cacheMisses--

						return apierrors.NewNotFound(corev1.Resource("pods"), key.Name)
					}

					return wrapped.Get(ctx, key, obj, opts...)
				},
			})
			racer := NewReconciler(lateCache, policies, loadPodFile(podFile), namespace, clock.RealClock{})

			Expect(mustPass(ctx, racer, name)).To(Equal(reconcile.Result{RequeueAfter: podTimeout}))
			Expect(cacheMisses).To(BeZero(), "the pass read no pod, and its create found the pod")
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write: the pod runs")
			Expect(podsOf(ctx, name)).To(HaveLen(1))
		})

	DescribeTable("records Succeeded when the pod ends or is older than its deadline, with the end in the message",
		func(ctx SpecContext, end func(context.Context, *testingclock.FakePassiveClock, *corev1.Pod), message string) {
			reconciler, fakeClock := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
			name := drainedNode(ctx, nodeEntries)
			mustPass(ctx, reconciler, name)
			pod := getPod(ctx, PodName(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1))

			end(ctx, fakeClock, pod)
			syncPod(ctx, pod.Name)

			Expect(mustPass(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
			Expect(logCollectedOf(getIncident(ctx, name))).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"The pod "+pod.Name+message,
			))
		},
		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestRunLogCollectorJob/job already exists and succeeded
		Entry(
			"a pod that succeeded",
			func(ctx context.Context, _ *testingclock.FakePassiveClock, pod *corev1.Pod) {
				endPod(ctx, pod.Name, corev1.PodSucceeded)
			},
			" of the log collection ended with the phase Succeeded",
		),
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
				fakeClock.SetTime(pod.CreationTimestamp.Add(podTimeout))
			},
			" of the log collection timed out after 5m0s",
		),
	)

	It("collects the logs again for a new occurrence of the entry, such as a repeated failure, and for a new entry "+
		"type, such as the copy of an escalation",
		func(ctx SpecContext) {
			reconciler, _ := newCollector(loadPolicies(ctx, collectRule(true)), podFile)
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				return []incidentv1alpha1.IncidentEntry{gpuEntry("GPU-0")}
			})
			mustPass(ctx, reconciler, name)
			uid := getIncident(ctx, name).UID
			firstPodName := PodName(uid, incidentv1alpha1.IncidentTypeDeviceFailed, 1)
			endPod(ctx, firstPodName, corev1.PodSucceeded)
			syncPod(ctx, firstPodName)
			mustPass(ctx, reconciler, name)

			By("the failure of the GPU ends, and the GPU fails again")
			repeated := gpuEntry("GPU-0")
			repeated.Impact[0].ReopenCount = 1
			setEntries(ctx, name, repeated)
			recordDrain(ctx, name, incidentv1alpha1.ReasonSucceeded)

			mustPass(ctx, reconciler, name)

			repeatPodName := PodName(uid, incidentv1alpha1.IncidentTypeDeviceFailed, 2)
			Expect(podsOf(ctx, name)).To(ConsistOf(HaveField("Name", firstPodName), HaveField("Name", repeatPodName)))

			By("the copy of the escalation in the entry of the node")
			setEntries(ctx, name, repeated, nodeEntry(name))
			recordDrain(ctx, name, incidentv1alpha1.ReasonSucceeded)

			mustPass(ctx, reconciler, name)

			nodePodName := PodName(uid, incidentv1alpha1.IncidentTypeNodeFailed, 1)
			Expect(podsOf(ctx, name)).To(ConsistOf(
				HaveField("Name", firstPodName),
				HaveField("Name", repeatPodName),
				HaveField("Name", nodePodName),
			))
		})
})

var _ = Describe("The logcollector controller in a manager", func() {
	It("makes the pod of a drained Incident, and records Succeeded when the pod ends", func(ctx SpecContext) {
		policies := loadPolicies(ctx, collectRule(true))
		name := drainedNode(ctx, nodeEntries)

		startManager(ctx, policies)

		podName := ""

		Eventually(func(g Gomega) {
			incident := getIncident(ctx, name)
			podName = PodName(incident.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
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

	It("runs no pass for a status write of another stage, such as the remediation", func(ctx SpecContext) {
		name := collectedNode(ctx)

		before, err := testenv.SettledPasses(ctx, Name)
		Expect(err).NotTo(HaveOccurred())

		remediated := incidentv1alpha1.StageCondition(
			getIncident(ctx, name),
			incidentv1alpha1.ConditionRemediated,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
			"Remediating by the spec",
		)
		applyStatus(ctx, name, remediationStage, &incidentv1alpha1.IncidentStatus{}, remediated)

		Consistently(func() (float64, error) { return testenv.Passes(Name) }).
			WithTimeout(2 * time.Second).
			Should(Equal(before))
	})

	DescribeTable("runs a pass for a change of each field of the Incident that the log collection reads",
		func(ctx SpecContext, change func(ctx context.Context, name string)) {
			name := collectedNode(ctx)

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

			change(ctx, name)

			Eventually(func() (float64, error) { return testenv.Passes(Name) }).
				Should(BeNumerically(">", before))
		},
		Entry("a new generation", func(ctx context.Context, name string) {
			setEntries(ctx, name, nodeEntry(name), gpuEntry("GPU-0"))
		}),
		Entry("the delete", func(ctx context.Context, name string) {
			markDeleted(ctx, name)
		}),
		Entry("the condition Drained", func(ctx context.Context, name string) {
			recordDrain(ctx, name, incidentv1alpha1.ReasonInProgress)
		}),
		Entry("its condition LogCollected", func(ctx context.Context, name string) {
			incident := getIncident(ctx, name)
			condition := *logCollectedOf(incident)
			condition.Message = "Changed by the spec"
			section := &incidentv1alpha1.IncidentStatus{LogCollection: incident.Status.LogCollection}
			applyStatus(ctx, name, Name, section, condition)
		}),
		Entry("its section", func(ctx context.Context, name string) {
			incident := getIncident(ctx, name)
			logCollection := incident.Status.LogCollection.DeepCopy()
			logCollection.ObservedGeneration = 0
			section := &incidentv1alpha1.IncidentStatus{LogCollection: logCollection}
			applyStatus(ctx, name, Name, section, *logCollectedOf(incident))
		}),
	)
})

// collectedNode runs the controller on a drained node, ends its pod, and returns the name of the node after the end.
func collectedNode(ctx context.Context) string {
	GinkgoHelper()

	policies := loadPolicies(ctx, collectRule(true))
	name := drainedNode(ctx, nodeEntries)

	startManager(ctx, policies)

	podName := PodName(getIncident(ctx, name).UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)
	Eventually(func() []corev1.Pod { return podsOf(ctx, name) }).Should(ConsistOf(HaveField("Name", podName)))

	endPod(ctx, podName, corev1.PodSucceeded)
	Eventually(func(g Gomega) {
		g.Expect(logCollectedOf(getIncident(ctx, name))).
			To(beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "ended with the phase Succeeded"))
	}).Should(Succeed())

	return name
}

// markDeleted deletes the Incident name while a finalizer of another owner keeps it until the end of the spec.
func markDeleted(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, holdFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		withoutFinalizers := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, incident, withoutFinalizers))).To(Succeed())
	})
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
