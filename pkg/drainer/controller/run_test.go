package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// mixedPolicies returns a rule with pod policies of the modes WaitForCompletion, Evict and DeleteAfterTimeout.
// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: podPolicyTestConfig
func mixedPolicies(namespace string, timeout time.Duration) incidentv1alpha1.PipelineRule {
	namespaces := []string{namespace}

	return drainRule(
		incidentv1alpha1.PodPolicy{
			Namespaces:  namespaces,
			PodSelector: labelled("protected", "yes"),
			Mode:        incidentv1alpha1.DrainModeWaitForCompletion,
		},
		incidentv1alpha1.PodPolicy{
			Namespaces: namespaces,
			PodSelector: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key:      "role",
					Operator: metav1.LabelSelectorOpIn,
					Values:   []string{"worker", "overlap"},
				}},
			},
			Mode: incidentv1alpha1.DrainModeEvict,
		},
		incidentv1alpha1.PodPolicy{
			Namespaces:  namespaces,
			PodSelector: labelled("role", "bounded"),
			Mode:        incidentv1alpha1.DrainModeDeleteAfterTimeout,
			Timeout:     &metav1.Duration{Duration: timeout},
		},
	)
}

// createClaim creates the ResourceClaim name with one request of deviceClass, which the scheduler allocated to driver.
func createClaim(ctx context.Context, namespace, name, request, deviceClass, driver string) {
	claim := &resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: resourcev1.ResourceClaimSpec{
			Devices: resourcev1.DeviceClaim{
				Requests: []resourcev1.DeviceRequest{{
					Name:    request,
					Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: deviceClass},
				}},
			},
		},
	}
	Expect(env.Client.Create(ctx, claim)).To(Succeed())

	claim.Status.Allocation = &resourcev1.AllocationResult{
		Devices: resourcev1.DeviceAllocationResult{
			Results: []resourcev1.DeviceRequestAllocationResult{{
				Request: request,
				Driver:  driver,
				Pool:    "node-0",
				Device:  "device-0",
			}},
		},
	}
	Expect(env.Client.Status().Update(ctx, claim)).To(Succeed())
}

// draPod is a pod of a row of the table of the drains of a GPU that pods use through DRA.
type draPod struct {
	// annotation is the device annotation of the node-agent, or "" for none.
	annotation string
	// claim is the claim of the pod spec, or a claim with no name for none.
	claim corev1.PodResourceClaim
	// boundClaim is the ResourceClaim that the scheduler generated for claim, or "" for none.
	boundClaim string
	// noClaimNeeded is true when the scheduler records that claim needs no ResourceClaim.
	noClaimNeeded bool
	// limitByDRA is the ResourceClaim through which a DRA driver serves the GPU limit of the pod, or "" for none.
	limitByDRA string
	// gpuLimit is true when the container has a GPU limit of the device plugin.
	gpuLimit bool
	// initGPULimit is true when an init container has a GPU limit of the device plugin.
	initGPULimit bool
}

// gpuTemplateClaim is a claim of a pod spec from a template, for which the scheduler generates a ResourceClaim.
var gpuTemplateClaim = corev1.PodResourceClaim{Name: "gpu", ResourceClaimTemplateName: new("gpu-template")}

// createDRAPod creates the pod name of the node as podCase says, and the status of its claims as the scheduler does.
func createDRAPod(ctx context.Context, namespace, name, nodeName string, podCase draPod) {
	createPod(ctx, namespace, name, nodeName, func(pod *corev1.Pod) {
		if podCase.annotation != "" {
			pod.Annotations = map[string]string{devices.PodDeviceAnnotationName: podCase.annotation}
		}

		if podCase.limitByDRA != "" || podCase.gpuLimit {
			pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
		}

		if podCase.initGPULimit {
			pod.Spec.InitContainers = []corev1.Container{{
				Name:  "setup",
				Image: "busybox",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}}
		}

		if podCase.claim.Name != "" {
			pod.Spec.ResourceClaims = []corev1.PodResourceClaim{podCase.claim}
		}
	})

	noClaimStatus := podCase.boundClaim == "" && !podCase.noClaimNeeded && podCase.limitByDRA == ""
	if noClaimStatus {
		return
	}

	pod := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, pod)).To(Succeed())

	switch {
	case podCase.boundClaim != "":
		pod.Status.ResourceClaimStatuses = []corev1.PodResourceClaimStatus{{
			Name:              podCase.claim.Name,
			ResourceClaimName: new(podCase.boundClaim),
		}}
	case podCase.noClaimNeeded:
		pod.Status.ResourceClaimStatuses = []corev1.PodResourceClaimStatus{{Name: podCase.claim.Name}}
	}

	if podCase.limitByDRA != "" {
		pod.Status.ExtendedResourceClaimStatus = &corev1.PodExtendedResourceClaimStatus{
			RequestMappings: []corev1.ContainerExtendedResourceRequest{{
				ContainerName: "worker",
				ResourceName:  "nvidia.com/gpu",
				RequestName:   "container-0-request-0",
			}},
			ResourceClaimName: podCase.limitByDRA,
		}
	}

	Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
}

// getPod reads the pod from the API server.
func getPod(ctx context.Context, namespace, name string) *corev1.Pod {
	GinkgoHelper()

	pod := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, pod)).To(Succeed())

	return pod
}

var _ = Describe("A drain that runs", func() {
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_HeldFaults_DrainAndRecordSucceeded/a fault of the whole node drains the node and records Succeeded
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestUpdateLane_Records_PutADrainThatRunsInTheSecondLane/an own-mode Running record of the session
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestUpdateLane_Records_PutADrainThatRunsInTheSecondLane/a Succeeded record
	// NVSentinel: node-drainer/pkg/queue/queue_test.go: TestPriorityQueue_DrainingNodesStayLowPriorityUntilCleared
	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateRecordedDrain_RecordedMethods_GiveTheNextStepOfTheRecord/a built-in drain with no pod left succeeds
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/empty completes
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheChangesBeforeCompletion_WaitsThenDrains/new match after snapshot
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/missing selector
	// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/action that is not scoped drains the full node
	It("evicts the pods of the node, waits for a change of its pods, records Succeeded, and moves a pod that comes later",
		func(ctx SpecContext) {
			policy := createPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			generation := getIncident(ctx, node.Name).Generation

			Expect(mustPass(ctx, reconciler, node.Name)).To(
				Equal(waitResult),
				"a drain that runs waits for a change of its pods",
			)
			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the node",
			))

			endPod(ctx, namespace, "app")

			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}), "a drain that ends asks for no requeue")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the node",
			))
			Expect(drainSection(ctx, node.Name)).To(
				haveDrainSection(evictPlan(incidentv1alpha1.IncidentTypeNodeFailed), generation, policy),
				"the end keeps the plan of the drain",
			)

			createPod(ctx, namespace, "late", node.Name)

			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(waitResult))
			Expect(evicted(ctx, namespace, "late")).To(BeTrue(), "the drain moves a pod that comes after its end")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the node",
			))
			Expect(drainPlan(ctx, node.Name)).To(Equal(evictPlan(incidentv1alpha1.IncidentTypeNodeFailed)))
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_HeldFaults_DrainAndRecordSucceeded/a GPU fault evicts only the pods of its GPU and a second fault of the GPU joins
	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/built-in partial drain
	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Partial drain in completed for matching entity, returning already drained for current partial drain
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestJoinTarget_Records_PreferTheScopeThenTheWholeNode/a Succeeded record of the scope with no open fault
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_DecisionWriteRefused_RunningDrainsStillEnd
	// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain covers the action on the same entity
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/CPU-only pod is neither drained nor blocks the drain
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod using the entity through a device plugin is drained
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod using another device of the entity type keeps running
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/CPU-only pod is neither drained nor blocks the drain
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerPartialDrain: Skip partial drain if pods using unhealthy GPU are already drained
	It("evicts only the pods of a failed GPU, and a second failure of the GPU gives a new plan of the same pods",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
			createPod(ctx, namespace, "cpu", node.Name)
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			recorded := startDrain(ctx, reconciler, node.Name)
			Expect(recorded.Devices).To(Equal([]incidentv1alpha1.EntitySelector{gpu("GPU-0")}))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the pods of gpu GPU-0",
			))

			mustPass(ctx, reconciler, node.Name)
			Expect(evicted(ctx, namespace, "gpu-0")).To(BeTrue())

			addReason(ctx, node.Name, "XidError")
			catchUp(ctx, node.Name)

			Expect(mustPass(ctx, reconciler, node.Name)).To(
				deadlineResult(2*evictionTimeout),
				"the partial drain waits until the evicted pod is overdue",
			)
			Expect(drainPlan(ctx, node.Name)).To(
				And(HaveField("Devices", Equal(recorded.Devices)), HaveField("Occurrence", BeEquivalentTo(2))),
				"a new impact of the entry is a new occurrence",
			)

			endPod(ctx, namespace, "gpu-0")

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the pods of gpu GPU-0",
			))
			Expect(evicted(ctx, namespace, "gpu-1")).To(BeFalse(), "the pod does not use GPU-0")
			Expect(evicted(ctx, namespace, "cpu")).To(BeFalse(), "the pod does not use GPU-0")
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_HeldFaults_DrainAndRecordSucceeded/a GPU drain goes on after its fault cleared
	It("goes on for a GPU whose impact is resolved while the impact of another GPU is open", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		pod := createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"), withLabels(map[string]string{"app": "gpu-0"}))
		runPod(ctx, pod)
		unblock := blockEvictions(ctx, namespace, "app", "gpu-0")
		createIncident(ctx, node.Name, gpuEntry("GPU-0", "GPU-1"))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, gpuKinds())

		startDrain(ctx, reconciler, node.Name)
		expectRefusedEviction(ctx, reconciler, node.Name)
		Expect(evicted(ctx, namespace, "gpu-0")).To(BeFalse())

		updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
			spec.Incidents[0].Impact[0].Resolved = true
		})
		catchUp(ctx, node.Name)

		expectRefusedEviction(ctx, reconciler, node.Name)
		Expect(drainPlan(ctx, node.Name).Devices).To(
			Equal([]incidentv1alpha1.EntitySelector{gpu("GPU-0"), gpu("GPU-1")}),
			"an impact that ends does not narrow the drain",
		)

		unblock()

		mustPass(ctx, reconciler, node.Name)
		Expect(evicted(ctx, namespace, "gpu-0")).To(BeTrue(), "the drain evicts the pod after the impact ended")

		endPod(ctx, namespace, "gpu-0")

		mustPass(ctx, reconciler, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
		Expect(drainPlan(ctx, node.Name).Devices).To(Equal([]incidentv1alpha1.EntitySelector{gpu("GPU-0"), gpu("GPU-1")}))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestJoinTarget_Records_PreferTheScopeThenTheWholeNode/a whole-node fault and a scoped record
	// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/no record and partial drain on does not cover a full drain
	It("widens a partial drain to the whole node for a failure of the node, in the pass that plans it",
		func(ctx SpecContext) {
			policy := createPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
			createPod(ctx, namespace, "cpu", node.Name)
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			Expect(startDrain(ctx, reconciler, node.Name).Devices).To(Equal([]incidentv1alpha1.EntitySelector{gpu("GPU-0")}))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the pods of gpu GPU-0",
			))

			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, nodeEntry(node.Name))
			})

			recorded := getIncident(ctx, node.Name).ResourceVersion
			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "the drainer waits for Quarantined")

			for _, name := range []string{"gpu-1", "cpu"} {
				Expect(evicted(ctx, namespace, name)).To(BeFalse(), "the partial drain does not move pod %s", name)
			}

			catchUp(ctx, node.Name)

			generation := getIncident(ctx, node.Name).Generation

			Expect(mustPass(ctx, reconciler, node.Name)).To(
				deadlineResult(evictionTimeout),
				"the drain of the whole node waits for the evicted pod until its deletion time",
			)
			Expect(drainSection(ctx, node.Name)).To(
				haveDrainSection(evictPlan(incidentv1alpha1.IncidentTypeNodeFailed), generation, policy),
			)
			Expect(drainedOf(ctx, node.Name)).To(And(
				haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "Draining the node"),
				HaveField("ObservedGeneration", generation),
			))

			for _, name := range []string{"gpu-0", "gpu-1", "cpu"} {
				Expect(evicted(ctx, namespace, name)).To(BeTrue(), "the pass that widens the drain moves pod %s", name)
			}
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain for AllowCompletion mode waits only for pods leveraging given GPU UUID
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/completion
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_AllowCompletion_NeverEndsWhileThePodRuns
	It("with the mode WaitForCompletion waits only for the pods of the failed GPU", func(ctx SpecContext) {
		createPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeWaitForCompletion}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		target := createPod(ctx, namespace, "running-pod-1", node.Name, onGPU("GPU-123"))
		createPod(ctx, namespace, "running-pod-2", node.Name, onGPU("GPU-456"))
		createPod(ctx, namespace, "running-pod-3", node.Name)
		createIncident(ctx, node.Name, gpuEntry("GPU-123"))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, gpuKinds())

		startDrain(ctx, reconciler, node.Name)

		for range 3 {
			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(waitResult))
		}

		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, ""))

		completePod(ctx, target)

		Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))

		for _, name := range []string{"running-pod-1", "running-pod-2", "running-pod-3"} {
			Expect(evicted(ctx, namespace, name)).To(BeFalse(), "WaitForCompletion evicts no pod")
		}
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain for ImmediateEviction mode only evicts NotReady but not Failed pods leveraging the given GPU UUID
	It("of a GPU evicts a pod that is not ready, and leaves a pod that failed", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		failed := createPod(ctx, namespace, "pod-1", node.Name, onGPU("GPU-123"))
		setPodStatus(ctx, failed, corev1.PodFailed, corev1.ConditionFalse, time.Now())
		notReady := createPod(ctx, namespace, "pod-2", node.Name, onGPU("GPU-123"))
		setPodStatus(ctx, notReady, corev1.PodRunning, corev1.ConditionFalse, time.Now().Add(-10*time.Minute))
		createIncident(ctx, node.Name, gpuEntry("GPU-123"))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, gpuKinds())

		startDrain(ctx, reconciler, node.Name)
		mustPass(ctx, reconciler, node.Name)

		Expect(evicted(ctx, namespace, "pod-2")).To(BeTrue(), "a pod that is not ready can still hold the GPU")
		Expect(evicted(ctx, namespace, "pod-1")).To(BeFalse(), "a pod that failed holds no device")
	})

	DescribeTable("of the whole node ends without a pod that cannot leave, and deletes no pod",
		func(ctx SpecContext, stuck func(ctx context.Context, pod *corev1.Pod)) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			stuck(ctx, createPod(ctx, namespace, "app", node.Name, withGrace(30)))
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the node",
			))
			Expect(gone(ctx, namespace, "app")).To(BeFalse(), "the drain deletes no pod")
		},
		Entry("a pod that is not ready for more than 5 minutes", func(ctx context.Context, pod *corev1.Pod) {
			setPodStatus(ctx, pod, corev1.PodRunning, corev1.ConditionFalse, time.Now().Add(-10*time.Minute))
		}),
		Entry("a pod that stays after its deletion time, which is the end of its grace period, and not one grace "+
			"period later",
			func(ctx context.Context, pod *corev1.Pod) {
				waitPast(deletePod(ctx, pod.Namespace, pod.Name, 1), 0)
			},
		),
	)

	It("of the whole node waits for a pod that is not ready for less than the NotReady limit of the drainer",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			notReady := createPod(ctx, namespace, "app", node.Name)
			setPodStatus(ctx, notReady, corev1.PodRunning, corev1.ConditionFalse, time.Now().Add(-10*time.Minute))
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := buildDrainer(ctx, nil, 15*time.Minute, nil)

			Expect(mustPass(ctx, reconciler, node.Name)).To(
				deadlineResult(5*time.Minute),
				"the pass waits for the end of the NotReady limit",
			)
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "a pod that is not ready for 10 minutes still moves")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the node",
			))
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain for DeleteAfterTimeout mode only evicts for pods leveraging given GPU UUID
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_OldFault_GetsTheFullTimeout/a record that started 61 minutes ago force-deletes the pod
	It("with the mode DeleteAfterTimeout deletes only the pods of the failed GPU after the timeout",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Minute)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "pod-1", node.Name, onGPU("GPU-123"))
			createPod(ctx, namespace, "pod-2", node.Name, onGPU("GPU-456"))
			createIncident(ctx, node.Name, gpuEntry("GPU-123"))
			quarantine(ctx, node)

			plan := &incidentv1alpha1.DrainPlan{
				Type:       incidentv1alpha1.IncidentTypeDeviceFailed,
				Devices:    []incidentv1alpha1.EntitySelector{gpu("GPU-123")},
				Policies:   []incidentv1alpha1.PodPolicy{timeoutPolicy(nil, time.Minute)},
				Occurrence: 1,
			}
			seedDrain(ctx, node.Name, plan, 2*time.Minute, metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress)
			reconciler := newDrainer(ctx, gpuKinds())

			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(waitResult))
			Expect(gone(ctx, namespace, "pod-1")).To(BeTrue(), "the timeout is over, so the drain deletes the pod")
			Expect(evicted(ctx, namespace, "pod-2")).To(BeFalse())

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain failure if GPU pod is missing device annotation
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheReadFails_DoesNotReportSuccess
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with GPU limit fails partial drain and is GPU-only drained
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/unannotated pod with a device-plugin limit fails the drain
	It("of a GPU fails, and moves no pod, while a pod with a GPU has no device annotation", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "running-pod-1", node.Name, func(pod *corev1.Pod) {
			onGPU("GPU-123")(pod)
			pod.Annotations = nil
		})
		createIncident(ctx, node.Name, gpuEntry("GPU-123"))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, gpuKinds())

		startDrain(ctx, reconciler, node.Name)

		for range 2 {
			_, err := pass(ctx, reconciler, node.Name)
			Expect(err).To(MatchError(ContainSubstring("missing device annotation")))
		}

		Expect(drainedOf(ctx, node.Name)).To(haveDrained(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
			"pod running-pod-1 is requesting devices but is missing device annotation",
		), "the condition names the cause of the wait")
		Expect(evicted(ctx, namespace, "running-pod-1")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims
	DescribeTable("of a GPU checks the device annotation of each DRA pod: it moves the pods of the GPU, and no pod, "+
		"also after the timeout, while a check fails",
		func(ctx SpecContext, podCase draPod, moves bool, wantErr string) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Minute)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createClaim(ctx, namespace, "gpu-generated", "device", "gpu.nvidia.com", "gpu.nvidia.com")
			createClaim(ctx, namespace, "nic-claim", "device", "nic.example.com", "nic.example.com")
			createClaim(ctx, namespace, "extended-gpu", "container-0-request-0", "gpu.nvidia.com", "gpu.nvidia.com")
			createClaim(ctx, namespace, "extended-other", "container-0-request-0", "gpu.nvidia.com", "other.example.com")
			createDRAPod(ctx, namespace, "app", node.Name, podCase)
			createIncident(ctx, node.Name, gpuEntry("GPU-1"))
			quarantine(ctx, node)

			plan := &incidentv1alpha1.DrainPlan{
				Type:       incidentv1alpha1.IncidentTypeDeviceFailed,
				Devices:    []incidentv1alpha1.EntitySelector{gpu("GPU-1")},
				Policies:   []incidentv1alpha1.PodPolicy{timeoutPolicy(nil, time.Minute)},
				Occurrence: 1,
			}
			seedDrain(ctx, node.Name, plan, 2*time.Minute, metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress)
			reconciler := newDrainer(ctx, gpuKinds())

			_, err := pass(ctx, reconciler, node.Name)
			if wantErr != "" {
				Expect(err).To(MatchError(ContainSubstring(wantErr)))
				Expect(gone(ctx, namespace, "app")).To(BeFalse(), "a drain that cannot check a pod deletes no pod, "+
					"also after its timeout")
				Expect(drainedOf(ctx, node.Name)).To(And(
					haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "Draining the pods of gpu GPU-1: "),
					HaveField("Message", ContainSubstring(wantErr)),
				), "the condition names the cause of the wait")

				return
			}

			Expect(err).NotTo(HaveOccurred())
			Expect(gone(ctx, namespace, "app")).To(Equal(moves))

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the pods of gpu GPU-1",
			))
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod with an entry for every DRA driver is drained without reading its claim
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod using the entity through DRA is drained
		Entry(
			"a pod whose generated claim has a GPU of the driver, with the entry of the driver in its annotation",
			draPod{
				annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`,
				claim:      gpuTemplateClaim,
				boundClaim: "gpu-generated",
			},
			true,
			"",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with GPU claim fails partial drain
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with generated GPU claim fails partial drain without reading the template
		Entry(
			"the same pod with no device annotation",
			draPod{claim: gpuTemplateClaim, boundClaim: "gpu-generated"},
			false,
			"is requesting devices but is missing device annotation",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose allocated GPU claim has no annotation entry fails partial drain
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod whose DeviceClass has no annotation entry fails the drain
		Entry(
			"a pod whose allocated claim has no entry of its driver in the annotation",
			draPod{
				annotation: `{"devices":{"nvidia.com/gpu":["GPU-0"]}}`,
				claim:      gpuTemplateClaim,
				boundClaim: "gpu-generated",
			},
			false,
			"is requesting a device of DRA driver gpu.nvidia.com but its device annotation has no entry for it",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with non-GPU claim is not a GPU pod
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod with a non-GPU claim is kept when it uses the entity
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims/pod whose generated claim uses a driver outside the entity type does not block the drain
		Entry(
			"a pod with a claim of a NIC, which does not stop the drain",
			draPod{claim: corev1.PodResourceClaim{Name: "nic", ResourceClaimName: new("nic-claim")}},
			false,
			"",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit a DRA driver serves is drained through the driver entry
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims/pod with an entry for the driver is drained
		Entry(
			"a pod whose GPU limit a DRA driver serves, with the entry of the driver",
			draPod{annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`, limitByDRA: "extended-gpu"},
			true,
			"",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit a DRA driver serves fails partial drain without a driver entry
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims/pod without an entry for the driver fails partial drain
		Entry(
			"the same pod with no entry of the driver",
			draPod{annotation: `{"devices":{"example.com/other":["X-1"]}}`, limitByDRA: "extended-gpu"},
			false,
			"is requesting resource nvidia.com/gpu through DRA driver gpu.nvidia.com but its device annotation has "+
				"no entry for it",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit an unlisted DRA driver serves fails partial drain
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit an unlisted DRA driver serves fails partial drain with that driver entry
		Entry(
			"a pod whose GPU limit a driver serves that the kind does not list: the error names the driver",
			draPod{annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`, limitByDRA: "extended-other"},
			false,
			"is served by DRA driver other.example.com, which the device kind does not list",
		),
	)

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices
	DescribeTable("of the whole node with onlyPodRequestingDevices moves only a pod that uses a configured device, and "+
		"the other pods stay and do not block the drain",
		func(ctx SpecContext, podCase draPod, moves bool, wantErr string) {
			createPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{
				Mode:                     incidentv1alpha1.DrainModeEvict,
				OnlyPodRequestingDevices: true,
			}))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createClaim(ctx, namespace, "gpu-claim", "device", "gpu.nvidia.com", "gpu.nvidia.com")
			createClaim(ctx, namespace, "gpu-generated", "device", "gpu.nvidia.com", "gpu.nvidia.com")
			createClaim(ctx, namespace, "nic-claim", "device", "nic.example.com", "nic.example.com")
			createDRAPod(ctx, namespace, "app", node.Name, podCase)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			_, err := pass(ctx, reconciler, node.Name)
			if wantErr != "" {
				Expect(err).To(MatchError(ContainSubstring(wantErr)))
				Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a drain that cannot check a pod moves no pod")
				Expect(drainedOf(ctx, node.Name)).To(haveDrained(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Draining the node",
				))

				return
			}

			Expect(err).NotTo(HaveOccurred())
			Expect(evicted(ctx, namespace, "app")).To(Equal(moves))

			if moves {
				endPod(ctx, namespace, "app")
				mustPass(ctx, reconciler, node.Name)
			}

			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the node",
			))
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod with an entry for every DRA driver is drained without reading its claim
		Entry(
			"a pod with the device annotation of the node-agent, also with a claim that is not in the cache",
			draPod{
				annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`,
				claim:      corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("missing-claim")},
			},
			true,
			"",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with GPU limit fails partial drain and is GPU-only drained
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/unannotated pod with a device-plugin limit fails the drain
		Entry("a pod with a GPU limit and no device annotation", draPod{gpuLimit: true}, true, ""),
		Entry("a pod whose init container has a GPU limit", draPod{initGPULimit: true}, true, ""),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with GPU claim fails partial drain
		Entry(
			"a pod with a claim of the GPU DeviceClass and no device annotation",
			draPod{claim: corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("gpu-claim")}},
			true,
			"",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with generated GPU claim fails partial drain without reading the template
		Entry(
			"a pod whose generated claim has the GPU DeviceClass",
			draPod{claim: gpuTemplateClaim, boundClaim: "gpu-generated"},
			true,
			"",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with non-GPU claim is not a GPU pod
		Entry(
			"a pod with a claim of a NIC, which no device kind lists",
			draPod{claim: corev1.PodResourceClaim{Name: "nic", ResourceClaimName: new("nic-claim")}},
			false,
			"",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod whose claim status says no claim was needed is not a GPU pod
		Entry("a pod whose claim needs no ResourceClaim", draPod{claim: gpuTemplateClaim, noClaimNeeded: true}, false, ""),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/CPU-only pod is neither drained nor blocks the drain
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/CPU-only pod is neither drained nor blocks the drain
		Entry("a pod with no device", draPod{}, false, ""),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with template claim but no bound claim fails closed
		Entry(
			"a pod whose claim has no ResourceClaim yet: the drain fails, and tries again",
			draPod{claim: gpuTemplateClaim},
			false,
			"no ResourceClaim is bound to the claim",
		),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with missing claim fails closed
		Entry(
			"a pod whose ResourceClaim is not in the cache: the drain fails, and tries again",
			draPod{claim: corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("missing-claim")}},
			false,
			"not found",
		),
	)

	It("of the whole node leaves the pods with no device of a policy with onlyPodRequestingDevices, and moves those of "+
		"a later policy without it",
		func(ctx SpecContext) {
			node := createNode(ctx, nil)
			devicesOnly := createNamespace(ctx)
			every := createNamespace(ctx)
			createPolicy(ctx, drainRule(
				incidentv1alpha1.PodPolicy{
					Namespaces:               []string{devicesOnly},
					Mode:                     incidentv1alpha1.DrainModeEvict,
					OnlyPodRequestingDevices: true,
				},
				incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
			))
			createPod(ctx, devicesOnly, "cpu", node.Name)
			createPod(ctx, devicesOnly, "gpu", node.Name, onGPU("GPU-1"))
			createPod(ctx, every, "cpu", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			mustPass(ctx, reconciler, node.Name)

			Expect(evicted(ctx, devicesOnly, "gpu")).To(BeTrue())
			Expect(evicted(ctx, every, "cpu")).To(BeTrue())
			Expect(evicted(ctx, devicesOnly, "cpu")).To(BeFalse(), "the first policy that selects a pod decides it")
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/DaemonSet pods are ignored during eviction
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformDetectsDaemonSetOwners
	It("leaves the pods of DaemonSets, the log collector pods of the Incidents and the test pods of the "+
		"ValidationRequests in the test namespace, and does not wait for them",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			testLabel := withLabels(map[string]string{incidentv1alpha1.ValidationTestLabel: "true"})
			testPod := uniqueName("validation-test")
			createPod(ctx, namespace, "daemonset-pod", node.Name, ownedBy("apps/v1", "DaemonSet"))
			createPod(ctx, namespace, "log-collector", node.Name, ownedBy(incidentv1alpha1.GroupVersion.String(), "Incident"))
			createPod(ctx, testNamespace, testPod, node.Name, ownedBy("batch/v1", "Job"), testLabel)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			mustPass(ctx, reconciler, node.Name)
			Expect(evicted(ctx, namespace, "app")).To(BeTrue())

			endPod(ctx, namespace, "app")

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
			Expect(evicted(ctx, namespace, "daemonset-pod")).To(BeFalse())
			Expect(evicted(ctx, namespace, "log-collector")).To(BeFalse())
			Expect(evicted(ctx, testNamespace, testPod)).To(BeFalse(), "the test verifies the recovery")
		})

	It("moves a pod with the label of a validation test outside the test namespace, as any other pod",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(
				ctx,
				namespace,
				"labelled",
				node.Name,
				withLabels(map[string]string{incidentv1alpha1.ValidationTestLabel: "true"}),
			)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			mustPass(ctx, reconciler, node.Name)

			Expect(evicted(ctx, namespace, "labelled")).To(BeTrue(), "only the test namespace holds test pods")
		})

	It("with the mode DeleteAfterTimeout counts the timeout from the first step of the drain, and not from the "+
		"creation of an older Incident or an earlier start of the quarantine, also after a restart",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "batch", node.Name)
			incident := createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantineStatus := &incidentv1alpha1.IncidentStatus{Quarantine: cordonSection.DeepCopy()}
			earlierQuarantine := metav1.Condition{
				Type:               incidentv1alpha1.ConditionQuarantined,
				Status:             metav1.ConditionTrue,
				Reason:             incidentv1alpha1.ReasonSucceeded,
				Message:            "set by the spec",
				LastTransitionTime: metav1.NewTime(time.Now().Add(-2 * time.Hour)),
			}

			_, err := stage.Record(ctx, env.Client, incident, quarantineStage, quarantineStatus, earlierQuarantine)
			Expect(err).NotTo(HaveOccurred())

			startDrain(ctx, newAgedDrainer(ctx, nil, 2*time.Hour), node.Name)
			started := drainSection(ctx, node.Name).StartedAt
			Expect(started).NotTo(BeNil(), "the first step records the start of the drain")

			restarted := newDrainer(ctx, nil)

			for range 2 {
				Expect(mustPass(ctx, restarted, node.Name)).To(deadlineResult(time.Hour))
			}

			Expect(evicted(ctx, namespace, "batch")).To(BeFalse(), "the pod gets the whole timeout")
			Expect(drainSection(ctx, node.Name).StartedAt).To(Equal(started), "a restart keeps the start")
		})

	It("with the mode DeleteAfterTimeout starts the timeout again for a new plan: the pods of a drain that widens to "+
		"the node get the whole timeout",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createPod(ctx, namespace, "cpu", node.Name)
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			startDrain(ctx, reconciler, node.Name)
			ageDrain(ctx, node.Name, 2*time.Hour)

			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, nodeEntry(node.Name))
			})
			catchUp(ctx, node.Name)

			Expect(mustPass(ctx, reconciler, node.Name)).To(deadlineResult(time.Hour))
			Expect(gone(ctx, namespace, "cpu")).To(BeFalse(), "the pods of the new plan get the whole timeout")
			Expect(gone(ctx, namespace, "gpu-0")).To(BeFalse())
			Expect(drainSection(ctx, node.Name).StartedAt.Time).To(BeTemporally(">", time.Now().Add(-time.Minute)))
		})

	It("with the mode DeleteAfterTimeout starts the timeout again for a repeated failure of the same devices",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			startDrain(ctx, reconciler, node.Name)
			ageDrain(ctx, node.Name, 2*time.Hour)

			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].ReopenCount = 1
			})
			catchUp(ctx, node.Name)

			Expect(mustPass(ctx, reconciler, node.Name)).To(deadlineResult(time.Hour))
			Expect(gone(ctx, namespace, "gpu-0")).To(BeFalse(), "the pods of the repeated failure get the whole timeout")
			Expect(drainSection(ctx, node.Name).StartedAt.Time).To(BeTemporally(">", time.Now().Add(-time.Minute)))
		})

	It("with the mode DeleteAfterTimeout names in Drained the pods that it deletes at the end of the timeout, and "+
		"writes the message again only for a change of the pods",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)

			for _, name := range []string{"batch-g", "batch-f", "batch-e", "batch-d", "batch-c", "batch-b", "batch-a"} {
				createPod(ctx, namespace, name, node.Name)
			}

			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			deleteAt := drainSection(ctx, node.Name).StartedAt.Add(time.Hour).UTC().Format(time.RFC3339)
			waiting := fmt.Sprintf(
				"Draining the node: waiting for these pods to finish, or the drain deletes them at %s: "+
					"%[2]s/batch-a, %[2]s/batch-b, %[2]s/batch-c, %[2]s/batch-d, %[2]s/batch-e, and 2 more",
				deleteAt,
				namespace,
			)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, waiting))

			before := getIncident(ctx, node.Name)
			mustPass(ctx, reconciler, node.Name)
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(before.ResourceVersion))

			endPod(ctx, namespace, "batch-a")
			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(HaveField("Message", ContainSubstring(namespace+"/batch-f, and 1 more")))
		})

	It("lists the refused evictions in the order of the pods, and writes nothing when the same evictions fail again",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			names := []string{"app-a", "app-b", "app-c", "app-d", "app-e"}

			for _, name := range slices.Backward(names) {
				runPod(ctx, createPod(ctx, namespace, name, node.Name, withLabels(map[string]string{"app": "blocked"})))
			}

			blockEvictions(ctx, namespace, "app", "blocked")
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			_, err := pass(ctx, reconciler, node.Name)
			Expect(err).To(HaveOccurred())

			message := drainedOf(ctx, node.Name).Message
			positions := make([]int, 0, len(names))

			for _, name := range names {
				positions = append(positions, strings.Index(message, "failed to evict pod "+namespace+"/"+name+":"))
			}

			Expect(positions).NotTo(ContainElement(-1), "each refusal is in %q", message)
			Expect(slices.IsSorted(positions)).To(BeTrue(), "the refusals are in the order of the pods in %q", message)

			before := getIncident(ctx, node.Name)

			_, err = pass(ctx, reconciler, node.Name)
			Expect(err).To(HaveOccurred())
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(before.ResourceVersion))
		})

	It("with two timeouts of DeleteAfterTimeout deletes the pods of the shorter timeout first", func(ctx SpecContext) {
		createPolicy(ctx, drainRule(
			timeoutPolicy(labelled("timeout", "long"), 5*time.Minute),
			timeoutPolicy(nil, time.Minute),
		))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "short", node.Name)
		createPod(ctx, namespace, "long", node.Name, withLabels(map[string]string{"timeout": "long"}))
		createIncident(ctx, node.Name, nodeEntry(node.Name))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, nil)
		startDrain(ctx, reconciler, node.Name)
		ageDrain(ctx, node.Name, 2*time.Minute)

		Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(waitResult))
		Expect(gone(ctx, namespace, "short")).To(BeTrue(), "the shorter timeout is over")
		Expect(gone(ctx, namespace, "long")).To(BeFalse())

		Expect(mustPass(ctx, reconciler, node.Name)).To(
			deadlineResult(3*time.Minute),
			"the next pass waits for the longer timeout",
		)
		Expect(gone(ctx, namespace, "long")).To(BeFalse())
	})

	It("with the mode Evict evicts a pod with the eviction timeout as its grace period, and deletes it when it stays "+
		"the eviction timeout after its deletion time",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name, onGPU("GPU-0"), withGrace(30))
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			startDrain(ctx, reconciler, node.Name)
			Expect(getPod(ctx, namespace, "app")).To(
				HaveField("DeletionGracePeriodSeconds", HaveValue(Equal(int64(evictionTimeout.Seconds())))),
				"the eviction sends the eviction timeout, not the grace period of the pod spec",
			)

			Expect(mustPass(ctx, reconciler, node.Name)).To(
				HaveField("RequeueAfter", And(BeNumerically(">", 0), BeNumerically("<=", 2*evictionTimeout))),
				"the pass waits until the eviction timeout after the deletion time",
			)
			Expect(gone(ctx, namespace, "app")).To(BeFalse(), "the pod has the time of its grace period")

			waitPast(getPod(ctx, namespace, "app"), int64(evictionTimeout.Seconds()))

			mustPass(ctx, reconciler, node.Name)
			Expect(gone(ctx, namespace, "app")).To(BeTrue(), "after the eviction timeout, the drain deletes the pod")
		})

	It("with the mode Evict deletes only the overdue pod, and keeps a running pod whose eviction a "+
		"PodDisruptionBudget refuses",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			runPod(ctx, createPod(ctx, namespace, "stuck", node.Name, onGPU("GPU-0"), withGrace(1)))
			runPod(ctx, createPod(
				ctx,
				namespace,
				"protected",
				node.Name,
				onGPU("GPU-0"),
				withLabels(map[string]string{"app": "protected"}),
			))
			blockEvictions(ctx, namespace, "app", "protected")
			terminating := deletePod(ctx, namespace, "stuck", 1)
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			waitPast(terminating, int64(evictionTimeout.Seconds()))

			expectRefusedEviction(ctx, reconciler, node.Name)
			Expect(gone(ctx, namespace, "stuck")).To(BeTrue(), "the overdue pod is deleted")
			Expect(evicted(ctx, namespace, "protected")).To(BeFalse(), "the budget keeps the running pod")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the pods of gpu GPU-0: ",
			), "the condition names the refused eviction")
		})

	DescribeTable("refuses the action on a pod that changes after the read of the pass, and leaves the pod as it is",
		func(ctx SpecContext, overdue bool) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			runPod(ctx, createPod(ctx, namespace, "app", node.Name, onGPU("GPU-0"), withGrace(1)))

			if overdue {
				waitPast(deletePod(ctx, namespace, "app", 1), int64(evictionTimeout.Seconds()))
			}

			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)

			var change func(ctx context.Context)

			intercept := &interceptor.Funcs{
				List: func(ctx context.Context, wrapped client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if err := wrapped.List(ctx, list, opts...); err != nil {
						return err
					}

					_, listsPods := list.(*corev1.PodList)
					listedNamespace := (&client.ListOptions{}).ApplyOptions(opts).Namespace

					changesPod := listsPods && change != nil && listedNamespace == namespace
					if !changesPod {
						return nil
					}

					act := change
					change = nil

					act(ctx)

					return nil
				},
			}
			reconciler := buildDrainer(ctx, gpuKinds(), notReadyTimeout, intercept)

			observed := getPod(ctx, namespace, "app")
			change = func(ctx context.Context) {
				changed := getPod(ctx, namespace, "app")
				changed.Labels = map[string]string{"changed": "yes"}
				Expect(env.Client.Update(ctx, changed)).To(Succeed())
			}

			_, err := pass(ctx, reconciler, node.Name)

			Expect(change).To(BeNil(), "the pod changes between the read and the action")
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "the API server refuses the action, error: %v", err)
			Expect(getPod(ctx, namespace, "app")).To(And(
				HaveField("UID", observed.UID),
				HaveField("Labels", HaveKeyWithValue("changed", "yes")),
				HaveField("DeletionTimestamp", Equal(observed.DeletionTimestamp)),
			))

			change = func(ctx context.Context) {
				endPod(ctx, namespace, "app")
				replacement := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: namespace},
					Spec: corev1.PodSpec{
						NodeName:   node.Name,
						Containers: []corev1.Container{{Name: "worker", Image: "busybox"}},
					},
				}
				onGPU("GPU-0")(replacement)
				Expect(env.Client.Create(ctx, replacement)).To(Succeed())
			}

			_, err = pass(ctx, reconciler, node.Name)

			Expect(change).To(BeNil(), "a new pod with the name replaces the pod between the read and the action")
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "the API server refuses the action, error: %v", err)
			Expect(getPod(ctx, namespace, "app")).To(And(
				HaveField("UID", Not(Equal(observed.UID))),
				HaveField("DeletionTimestamp", BeNil()),
			))
		},
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestSendEvictionRequestForPodAndForceDeletePods_StaleObservation_RejectsActions/evict
		Entry("an eviction", false),
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestSendEvictionRequestForPodAndForceDeletePods_StaleObservation_RejectsActions/delete
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestCheckIfObservedPodsAreEvictedInImmediateMode_RelabelledPods_RejectsStaleDeletion/completion
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestCheckIfObservedPodsAreEvictedInImmediateMode_RelabelledPods_RejectsStaleDeletion/unmatched
		Entry("a forced deletion", true),
	)
})

var _ = Describe("The pod policies of a drain", func() {
	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesMixedModesAndRestart_PreservesDrainModes
	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_DeleteAfterTimeoutThenAllowCompletion
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreDrain_CrashAfterTheRecord_ActsOnceAfterRestart/built-in drain: the evictions fail until the restart
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/immediate first
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/timeout before completion
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/first policy wins
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/unmatched does not block completion
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/first match wins over immediate
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/namespace restriction
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/unmatched stays outside scope
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/unlabelled stays outside scope
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/namespace restriction
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherLabelKeys_NamespaceOnlyConfig_ReturnsNoKeys
	// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestExcludedPodTransform_PodPolicyLabels_PreservesOnlyRequiredKeys
	It("move each pod in the mode of its pod policy, across a restart, and leave the pods they do not select",
		func(ctx SpecContext) {
			workloads, unmanaged := createNamespace(ctx), createNamespace(ctx)
			createPolicy(ctx, mixedPolicies(workloads, 5*time.Minute))
			node := createNode(ctx, nil)
			other := createNode(ctx, nil)

			createPod(ctx, workloads, "immediate", node.Name, withLabels(map[string]string{"role": "worker"}))
			createPod(ctx, workloads, "unmatched", node.Name)
			protected := createPod(
				ctx,
				workloads,
				"protected",
				node.Name,
				withLabels(map[string]string{"role": "overlap", "protected": "yes"}),
			)
			createPod(ctx, workloads, "bounded", node.Name, withLabels(map[string]string{"role": "bounded"}))
			createPod(ctx, unmanaged, "outside-policy-namespace", node.Name, withLabels(map[string]string{"role": "worker"}))
			createPod(ctx, workloads, "other-node", other.Name, withLabels(map[string]string{"role": "worker"}))
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			mustPass(ctx, reconciler, node.Name)
			Expect(evicted(ctx, workloads, "immediate")).To(BeTrue())

			endPod(ctx, workloads, "immediate")

			running := func(namespace string, names ...string) {
				for _, name := range names {
					Expect(evicted(ctx, namespace, name)).To(BeFalse(), "pod %s/%s must not move", namespace, name)
				}
			}

			running(workloads, "unmatched", "protected", "bounded", "other-node")
			running(unmanaged, "outside-policy-namespace")

			Expect(mustPass(ctx, reconciler, node.Name)).To(
				deadlineResult(5*time.Minute),
				"the bounded pod waits for its timeout",
			)
			running(workloads, "protected", "bounded")

			ageDrain(ctx, node.Name, 6*time.Minute)
			restarted := newDrainer(ctx, nil)

			mustPass(ctx, restarted, node.Name)
			Expect(gone(ctx, workloads, "bounded")).To(BeTrue(), "only the bounded pod goes after its timeout")
			running(workloads, "protected")

			Expect(mustPass(ctx, restarted, node.Name)).To(Equal(waitResult), "the drain waits for the protected pod")
			running(workloads, "unmatched")

			completePod(ctx, protected)

			mustPass(ctx, restarted, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
			running(workloads, "unmatched", "other-node")
			running(unmanaged, "outside-policy-namespace")
		})

	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesPartialTerminationTimeout_DeletesOnlySelectedGPU
	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheChangesBeforeCompletion_WaitsThenDrains/mode changes during immediate deletion
	It("delete the overdue pod of the mode Evict as the one action of its pass, and run the next mode in the next "+
		"pass",
		func(ctx SpecContext) {
			namespace := createNamespace(ctx)
			createPolicy(ctx, mixedPolicies(namespace, time.Minute))
			node := createNode(ctx, nil)
			immediate := createPod(
				ctx,
				namespace,
				"immediate",
				node.Name,
				onGPU("GPU-0"),
				withGrace(1),
				withLabels(map[string]string{"role": "worker"}),
			)
			runPod(ctx, immediate)
			createPod(ctx, namespace, "bounded", node.Name, onGPU("GPU-0"), withLabels(map[string]string{"role": "bounded"}))

			terminating := deletePod(ctx, namespace, "immediate", 1)

			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)

			plan := &incidentv1alpha1.DrainPlan{
				Type:       incidentv1alpha1.IncidentTypeDeviceFailed,
				Devices:    []incidentv1alpha1.EntitySelector{gpu("GPU-0")},
				Policies:   mixedPolicies(namespace, time.Minute).Drain.Policies,
				Occurrence: 1,
			}
			seedDrain(ctx, node.Name, plan, 2*time.Minute, metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress)
			reconciler := newDrainer(ctx, gpuKinds())

			waitPast(terminating, int64(evictionTimeout.Seconds()))

			mustPass(ctx, reconciler, node.Name)
			Expect(gone(ctx, namespace, "immediate")).To(BeTrue())
			Expect(gone(ctx, namespace, "bounded")).To(BeFalse(), "the forced deletion is the one action of the pass")

			mustPass(ctx, reconciler, node.Name)
			Expect(gone(ctx, namespace, "bounded")).To(BeTrue(), "the next pass deletes the pods of DeleteAfterTimeout")

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
		})

	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesOwnerKinds_EvictsOnlySelectedOwners
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/selector and owner kind match
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/owner kind alone matches
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/any listed kind matches
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/selector does not widen owner kinds
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/kind is case sensitive
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/bare pod stays outside scope
	// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestExcludedPodTransform_OwnerReferences_PreservesControllerFlag
	It("with owner kinds and a selector move only the pods that the selector selects and whose controller has a "+
		"listed kind",
		func(ctx SpecContext) {
			namespace := createNamespace(ctx)
			createPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{
				Namespaces:  []string{namespace},
				PodSelector: labelled("drain", "yes"),
				OwnerKinds:  []string{"StatefulSet", "Job"},
				Mode:        incidentv1alpha1.DrainModeEvict,
			}))
			node := createNode(ctx, nil)
			selected := withLabels(map[string]string{"drain": "yes"})
			createPod(ctx, namespace, "stateful", node.Name, ownedBy("apps/v1", "StatefulSet"), selected)
			createPod(ctx, namespace, "job", node.Name, ownedBy("batch/v1", "Job"), selected)
			createPod(ctx, namespace, "replicated", node.Name, ownedBy("apps/v1", "ReplicaSet"), selected)
			createPod(ctx, namespace, "unselected", node.Name, ownedBy("apps/v1", "StatefulSet"))
			createPod(ctx, namespace, "bare", node.Name, selected)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			stays := func() {
				for _, name := range []string{"replicated", "unselected", "bare"} {
					Expect(evicted(ctx, namespace, name)).To(BeFalse(), "pod %s must not move", name)
				}
			}

			startDrain(ctx, reconciler, node.Name)
			mustPass(ctx, reconciler, node.Name)
			Expect(evicted(ctx, namespace, "stateful")).To(BeTrue())
			Expect(evicted(ctx, namespace, "job")).To(BeTrue(), "each listed kind selects")
			stays()

			endPod(ctx, namespace, "stateful")
			endPod(ctx, namespace, "job")

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
			stays()
		})

	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesRelabel_ObservesNewModeAndPreservesUnmatchedPods
	It("move a relabelled pod in the mode of its new labels, and leave the pod that they do not select",
		func(ctx SpecContext) {
			namespace := createNamespace(ctx)
			createPolicy(ctx, mixedPolicies(namespace, 5*time.Minute))
			node := createNode(ctx, nil)
			createPod(ctx, namespace, "selected", node.Name, withLabels(map[string]string{"protected": "yes"}))
			createPod(ctx, namespace, "unmatched", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(waitResult), "the drain waits for the selected pod")
			Expect(evicted(ctx, namespace, "selected")).To(BeFalse())

			selected := getPod(ctx, namespace, "selected")
			selected.Labels = map[string]string{"role": "worker"}
			Expect(env.Client.Update(ctx, selected)).To(Succeed())

			mustPass(ctx, reconciler, node.Name)
			Expect(evicted(ctx, namespace, "selected")).To(BeTrue(), "the new labels select the mode Evict")

			endPod(ctx, namespace, "selected")

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
			Expect(evicted(ctx, namespace, "unmatched")).To(BeFalse())
		})

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/kube-system
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/kube-public
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/nvsentinel
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/user-kube-system
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/workload
	It("with the mode Skip leave the pods of the namespaces that their globs match, and move the pods of the other "+
		"namespaces",
		func(ctx SpecContext) {
			prefix := uniqueName("system")
			skipped := createNamedNamespace(ctx, prefix+"-agents")
			near := createNamedNamespace(ctx, "user-"+prefix+"-agents")
			createPolicy(ctx, drainRule(
				incidentv1alpha1.PodPolicy{
					Namespaces: []string{prefix + "-*"},
					Mode:       incidentv1alpha1.DrainModeSkip,
				},
				incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
			))
			node := createNode(ctx, nil)
			createPod(ctx, skipped, "agent", node.Name)
			createPod(ctx, near, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			Expect(evicted(ctx, near, "app")).To(BeTrue(), "a glob matches the whole name of a namespace")
			Expect(evicted(ctx, skipped, "agent")).To(BeFalse())

			endPod(ctx, near, "app")

			mustPass(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the node",
			))
			Expect(evicted(ctx, skipped, "agent")).To(BeFalse(), "a pod of the mode Skip does not hold up the end")
		})
})
