//go:build e2e

package flows

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/gang"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The policies, the namespaces and the checks of F9.
const (
	// f9PreflightPolicy is the LifecyclePolicy of the Preflight rules of F9.
	f9PreflightPolicy = "e2e-f9-preflight"
	// f9GangRule is the Preflight rule of the gangs, which the pods of a gang record.
	f9GangRule = "f9-gangs"
	// f9ChecksNamespace names the namespaces of the Preflight rule of the checks with glob lists.
	f9ChecksNamespace = "checks"
	// f9GangNamespace names the namespaces of the Preflight rule of the gangs.
	f9GangNamespace = "gang"
	// f9ReportNamespace names the namespaces of the Preflight rule of the check that reports.
	f9ReportNamespace = "report"
	// f9OtherNamespace names a namespace that no Preflight rule selects.
	f9OtherNamespace = "other"
	// f9InheritCheck is the stand-in check that copies the workload variables and mounts of its glob lists.
	f9InheritCheck = "e2e-f9-check-inherit"
	// f9PlainCheck is the stand-in check with no glob list.
	f9PlainCheck = "e2e-f9-check-plain"
	// f9ReportCheck is the stand-in check that reports the incident in the annotation f9FaultAnnotation of its node.
	f9ReportCheck = "e2e-f9-check-report"
	// f9GangCheck is the stand-in check that waits for the peers of its gang.
	f9GangCheck = "e2e-f9-check-gang"
	// f9CheckImage is the image of the stand-in checks. A real node pulls it from Docker Hub once.
	//
	//renovate:datasource=docker depName=busybox
	f9CheckImage = "busybox:1.36@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
	// f9PodSecurityLabel is the label of the Pod Security level of a namespace, which the kube-apiserver enforces.
	f9PodSecurityLabel = "pod-security.kubernetes.io/enforce"
	// f9GPUClaim is the claim of a GPU of a dry run, with the ResourceClaimTemplate of the GPU pods of the framework.
	f9GPUClaim = "gpu"
)

// The workload variable and the workload mount that f9InheritCheck copies.
const (
	// f9FabricVariable is the workload variable that f9InheritCheck copies.
	f9FabricVariable = "E2E_FABRIC_MODE"
	// f9FabricVolume is the workload volume, whose mount f9InheritCheck copies.
	f9FabricVolume = "e2e-fabric"
	// f9FabricPath is the path of the mount of f9FabricVolume.
	f9FabricPath = "/e2e-fabric"
	// f9CheckScript writes the node of the check, the variable f9FabricVariable and the mount f9FabricPath to its message.
	f9CheckScript = `echo -n "${NODE_NAME}/${E2E_FABRIC_MODE}/$(test -d /e2e-fabric && echo mounted)" ` +
		`> /dev/termination-log`
)

// The reports of a failed check of F9.
const (
	// f9Reason is the reason of the fault of the faulty node, which f9ReportCheck reports.
	f9Reason = "F9PreflightCheckFailed"
	// f9FaultAnnotation is the node annotation with the incident that f9ReportCheck reports, as JSON.
	f9FaultAnnotation = framework.TestLabelPrefix + "preflight-incident"
	// f9FaultIncident is the incident of f9FaultAnnotation: a critical fault of the node, with a reboot.
	f9FaultIncident = `{"reason":"` + f9Reason + `","status":"CRITICAL","remediationLadder":[{"scope":"NODE",` +
		`"suggestedAction":"` + framework.DefaultAction + `"}]}`
	// f9CheckAccount is the service account of the workloads of the reports, which lets their check read its node.
	f9CheckAccount = "e2e-f9-check"
	// f9HealthCheckClient is the DaemonSet of the health check client, whose image runs f9ReportCheck.
	f9HealthCheckClient = "health-check-client"
	// f9NodeReader is the ClusterRole of the health check client, which reads the Nodes.
	f9NodeReader = "health-check-client"
	// f9Workload is the Deployment of the reports: one pod with a GPU, which prefers the faulty node.
	f9Workload = "e2e-f9-workload"
	// f9NodeAgent is the DaemonSet and the ServiceAccount of the node-agent, whose incident relay gets the reports.
	f9NodeAgent = "node-agent"
	// f9RelayAgent is the agent of the reports that the node-agent relays.
	f9RelayAgent = sharedtypes.ReleaseNamespace + "/" + f9NodeAgent
	// f9InfoOnlyFlag is the flag of the node-agent that relays each incident with the status INFO.
	f9InfoOnlyFlag = "--incident-relay-info-only"
	// f9TrustedRole is the Role of the chart that lets the node-agent relay the incidents of its node with each status.
	f9TrustedRole = "reporter-incidents-all"
)

// The gang of F9.
const (
	// f9PodGroup is the stand-in PodGroup of the gang.
	f9PodGroup = "e2e-f9-gang"
	// f9GangScheduler is the name of the stand-in scheduler of the gang rule: the start of the IDs of its gangs.
	f9GangScheduler = "e2e"
	// f9PodGroupAnnotation names the PodGroup of a pod.
	f9PodGroupAnnotation = framework.TestLabelPrefix + "pod-group"
)

// f9GangScript waits for the size and the peers of the gang ConfigMap, and writes the size and the rank.
const f9GangScript = `dir="${GANG_CONFIG_DIR}"
end=$(( $(date +%s) + GANG_TIMEOUT_SECONDS ))
while :; do
  count=$(cat "${dir}/expected_count" 2>/dev/null)
  peers=$(grep -c . "${dir}/peers" 2>/dev/null)
  if [ "${count:-0}" -gt 0 ] && [ "${peers:-0}" -ge "${count}" ]; then break; fi
  if [ "$(date +%s)" -ge "${end}" ]; then echo -n "timeout" > /dev/termination-log; exit 3; fi
  sleep 2
done
if [ "$(cut -d';' -f4 "${dir}/peers" | sort -u | grep -c .)" -ne 1 ]; then
  echo -n "checks differ" > /dev/termination-log; exit 2
fi
rank=$(grep "^${POD_NAME};" "${dir}/peers" | cut -d';' -f3)
echo -n "${count}/${rank}" > /dev/termination-log`

// f9PodGroupGVK is the kind of the stand-in PodGroup, which has the size of its gang in spec.minMember.
var f9PodGroupGVK = schema.GroupVersionKind{
	Group:   "e2e.accelerator-health.node.x-k8s.io",
	Version: "v1alpha1",
	Kind:    "PodGroup",
}

// f9Policies returns the Preflight rules, the policy of the faults and the stand-in checks of F9. It reads the cluster.
func f9Policies() []client.Object {
	inheritTest := f9Test(f9InheritCheck, f9CheckImage, []string{"sh", "-c", f9CheckScript}, nil)
	inheritTest.Spec.EnvPatterns = []string{"E2E_FABRIC_*"}
	inheritTest.Spec.VolumeMountPatterns = []string{f9FabricVolume + "*"}

	return []client.Object{
		f9LifecyclePolicy(),
		f9FaultPolicy(),
		inheritTest,
		f9Test(f9PlainCheck, f9CheckImage, []string{"sh", "-c", f9CheckScript}, nil),
		f9Test(f9GangCheck, f9CheckImage, []string{"sh", "-c", f9GangScript}, nil),
		f9Test(
			f9ReportCheck,
			f9HealthCheckImage(),
			[]string{"/health-check-client"},
			[]string{
				"--once",
				"--annotation=" + f9FaultAnnotation,
				"--address=$(" + incidentv1alpha1.PreflightAddressVariable + ")",
			},
		),
	}
}

// f9LifecyclePolicy returns the Preflight rules of F9: the checks, the report and the gang, each in its own namespaces.
func f9LifecyclePolicy() *incidentv1alpha1.LifecyclePolicy {
	resource, _ := meta.UnsafeGuessKindToResource(f9PodGroupGVK)

	gangs := f9PreflightRule(f9GangRule, f9GangNamespace, f9GangCheck)
	gangs.GangDiscovery = &incidentv1alpha1.GangDiscovery{
		Type:           incidentv1alpha1.GangDiscoveryPodGroup,
		Timeout:        metav1.Duration{Duration: 10 * time.Minute},
		Name:           f9GangScheduler,
		AnnotationKeys: []string{f9PodGroupAnnotation},
		PodGroupGVR: &incidentv1alpha1.GroupVersionResource{
			Group:    f9PodGroupGVK.Group,
			Version:  f9PodGroupGVK.Version,
			Resource: resource.Resource,
		},
		MinCountExpr: "podGroup.spec.minMember",
	}

	return &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: f9PreflightPolicy},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{
				f9PreflightRule("f9-checks", f9ChecksNamespace, f9InheritCheck, f9PlainCheck),
				f9PreflightRule("f9-reports", f9ReportNamespace, f9ReportCheck),
				gangs,
			},
		},
	}
}

// f9PreflightRule returns a Preflight rule with the checks of the tests for a pod with a claim in its namespaces.
func f9PreflightRule(ruleName, namespaceName string, tests ...string) incidentv1alpha1.LifecycleRule {
	rule := incidentv1alpha1.LifecycleRule{
		Name:    ruleName,
		Trigger: incidentv1alpha1.LifecycleTriggerPreflight,
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{{
				Kind:       incidentv1alpha1.RuleKindPod,
				Namespace:  flowNamespacePrefix("f9") + namespaceName + "-*",
				Expression: "has(pod.spec.resourceClaims)",
			}},
		},
	}

	for _, test := range tests {
		rule.Tests = append(rule.Tests, incidentv1alpha1.ValidationTestReference{Name: test})
	}

	return rule
}

// f9FaultPolicy returns the policy of the faults of F9: a cordon with no taint, so the node-agent can roll out on it.
func f9FaultPolicy() *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-f9"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:  "f9-faults",
				Match: flowMatch("f9", f9Reason),
				Quarantine: &incidentv1alpha1.QuarantinePolicy{
					Enabled: true,
					Cordon:  &incidentv1alpha1.Cordon{Enabled: true},
				},
				Drain: &incidentv1alpha1.DrainPolicy{
					Enabled: true,
					PodPolicies: []incidentv1alpha1.PodPolicy{{
						Namespaces: []string{flowNamespacePrefix("f9") + "*"},
						Mode:       incidentv1alpha1.DrainModeEvict,
					}},
				},
			}},
		},
	}
}

// f9Test returns the ValidationTest name, whose Pod template runs one container of the name as the check.
func f9Test(name, image string, command, args []string) *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	container := map[string]any{
		"name":    name,
		"image":   image,
		"command": command,
	}
	if len(args) > 0 {
		container["args"] = args
	}

	raw, err := json.Marshal(map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"spec":       map[string]any{"containers": []any{container}},
	})
	Expect(err).NotTo(HaveOccurred())

	return &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       incidentv1alpha1.ValidationTestSpec{Template: &runtime.RawExtension{Raw: raw}},
	}
}

// f9HealthCheckImage returns the image of the DaemonSet of the health check client.
func f9HealthCheckImage() string {
	GinkgoHelper()

	ctx, cancel := context.WithTimeout(context.Background(), framework.Timeout)
	defer cancel()

	daemonSet, err := f.Clientset.AppsV1().
		DaemonSets(sharedtypes.ReleaseNamespace).
		Get(ctx, f9HealthCheckClient, metav1.GetOptions{})
	Expect(err).NotTo(HaveOccurred(), "no DaemonSet of the health check client")

	return daemonSet.Spec.Template.Spec.Containers[0].Image
}

// A GPU workload on the two real workers: the checks of its pods and of a gang, and the reports of a failed check.
var _ = Describe("Flow F9: a GPU workload with checks", func() {
	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: webhook injected per-container inheritance config on both pods
	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: preflight init containers pass (exitCode=0)
	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: gang ConfigMap has expected_count=2 and 2 peers
	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: gang ConfigMap is garbage-collected with PodGroup owner
	It("runs the checks of a pod and of a gang, relays a failed check as INFO, and in the trusted mode quarantines "+
		"the node of the failed check and moves the workload to the other worker",
		func(ctx SpecContext) {
			nodeNames := selectFlowNodes(ctx, "f9", framework.Real, 2)
			faultyNodeName, healthyNodeName := nodeNames[0], nodeNames[1]

			f9AllowPodGroups(ctx)

			By("a pod with a GPU gets the checks of its rule, with the workload variables and mounts")

			checksNamespace := f9CreatePrivilegedNamespace(ctx, f9ChecksNamespace)
			f9WaitForChecks(ctx, checksNamespace, []string{f9InheritCheck, f9PlainCheck})

			checkedPods := f.CreateGPUPods(ctx, checksNamespace, faultyNodeName, 1, f9WithFabric)
			f.WaitForPodsRunning(ctx, checksNamespace, checkedPods)

			checkedPod, err := f.GetPod(ctx, checksNamespace, checkedPods[0])
			Expect(err).NotTo(HaveOccurred())
			Expect(f9InitContainerNames(checkedPod)).To(Equal([]string{f9InheritCheck, f9PlainCheck}))

			messages := map[string]string{}

			for _, initStatus := range checkedPod.Status.InitContainerStatuses {
				Expect(initStatus.State.Terminated).NotTo(BeNil(), "the check %s has not ended", initStatus.Name)
				Expect(initStatus.State.Terminated.ExitCode).To(BeZero(), "the check %s failed", initStatus.Name)
				messages[initStatus.Name] = initStatus.State.Terminated.Message
			}

			Expect(messages).To(Equal(map[string]string{
				f9InheritCheck: faultyNodeName + "/e2e/mounted",
				f9PlainCheck:   faultyNodeName + "//",
			}))
			Expect(f.DeleteNamespace(ctx, checksNamespace)).To(Succeed())

			By("a pod with a GPU in a namespace of no Preflight rule gets no check")

			otherNamespace := createFlowNamespace(ctx, "f9", f9OtherNamespace)

			var otherChecks []string

			Eventually(ctx, func() error {
				var err error

				otherChecks, err = f9DryRunChecks(ctx, otherNamespace)

				return err
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed(), "the dry run of a pod of the namespace %s", otherNamespace)
			Expect(otherChecks).To(BeEmpty())

			By("the gang pods get the gang check, the gang volume, the gang variables, the records and the label")

			gangNamespace := f9CreatePrivilegedNamespace(ctx, f9GangNamespace)
			f9WaitForChecks(ctx, gangNamespace, []string{f9GangCheck}, f9WithPodGroup)
			f9CreatePodGroup(ctx, gangNamespace, len(nodeNames))

			var gangPods []string
			for _, nodeName := range nodeNames {
				gangPods = append(gangPods, f.CreateGPUPods(ctx, gangNamespace, nodeName, 1, f9WithPodGroup)...)
			}

			gangID := fmt.Sprintf("%s-%s-%s", f9GangScheduler, gangNamespace, f9PodGroup)

			for _, name := range gangPods {
				pod, err := f.GetPod(ctx, gangNamespace, name)
				Expect(err).NotTo(HaveOccurred())
				Expect(f9InitContainerNames(pod)).To(Equal([]string{f9GangCheck}), "the checks of the pod %s", name)

				gangConfigMapName := healthcache.GangConfigMap(pod)
				Expect(gangConfigMapName).To(Equal(gang.ConfigMapName(gangID)), "the gang volume of the pod %s", name)
				Expect(pod.Spec.InitContainers[0].Env).To(
					ContainElements(
						corev1.EnvVar{Name: "GANG_ID", Value: gangID},
						corev1.EnvVar{Name: "GANG_CONFIG_DIR", Value: gang.ConfigMapMountPath},
						corev1.EnvVar{Name: "GANG_TIMEOUT_SECONDS", Value: "600"},
						corev1.EnvVar{Name: "MASTER_PORT", Value: "29500"},
					),
					"the gang variables of the pod %s",
					name,
				)
				Expect(pod.Annotations).To(
					And(
						HaveKeyWithValue(
							incidentv1alpha1.PreflightRuleAnnotation,
							incidentv1alpha1.RuleName(f9PreflightPolicy, f9GangRule),
						),
						HaveKeyWithValue(incidentv1alpha1.PreflightPodGroupAnnotation, f9PodGroup),
						HaveKeyWithValue(incidentv1alpha1.PreflightChecksAnnotation, f9GangCheck),
					),
					"the records of the pod %s",
					name,
				)
				Expect(pod.Labels).To(HaveKeyWithValue(incidentv1alpha1.PreflightLabel, "true"), "the label of the pod %s", name)
			}

			By("the check of each gang pod waits for both peers, and finds the size of the gang and the rank of its pod")
			f.WaitForPodsRunning(ctx, gangNamespace, gangPods)

			var gangMessages []string

			for _, name := range gangPods {
				pod, err := f.GetPod(ctx, gangNamespace, name)
				Expect(err).NotTo(HaveOccurred())
				Expect(pod.Status.InitContainerStatuses).To(
					ConsistOf(And(
						HaveField("Name", f9GangCheck),
						HaveField("State.Terminated.ExitCode", BeZero()),
					)),
					"the check of the pod %s passes",
					name,
				)

				gangMessages = append(gangMessages, pod.Status.InitContainerStatuses[0].State.Terminated.Message)
			}

			Expect(gangMessages).To(ConsistOf("2/0", "2/1"))

			By("the gang ConfigMap has the label of the webhook, the size of the PodGroup and the peers in name order")

			var (
				peers         []string
				masterAddress string
			)

			for _, name := range slices.Sorted(slices.Values(gangPods)) {
				pod, err := f.GetPod(ctx, gangNamespace, name)
				Expect(err).NotTo(HaveOccurred())

				if masterAddress == "" {
					masterAddress = pod.Status.PodIP
				}

				peers = append(peers, fmt.Sprintf("%s;%s;%d;%s", name, pod.Status.PodIP, len(peers), f9GangCheck))
			}

			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: gangNamespace, Name: gang.ConfigMapName(gangID)},
			}
			Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())
			Expect(configMap.Labels).To(Equal(map[string]string{incidentv1alpha1.PreflightLabel: "true"}))
			Expect(configMap.Data).To(Equal(map[string]string{
				gang.DataKeyGangID:        gangID,
				gang.DataKeyExpectedCount: "2",
				gang.DataKeyPeers:         strings.Join(peers, "\n"),
				gang.DataKeyMasterAddr:    masterAddress,
				gang.DataKeyMasterPort:    "29500",
			}))

			By("the delete of the PodGroup deletes the gang ConfigMap")

			podGroup := &unstructured.Unstructured{}
			podGroup.SetGroupVersionKind(f9PodGroupGVK)
			Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: gangNamespace, Name: f9PodGroup}, podGroup)).To(Succeed())

			Expect(configMap.OwnerReferences).To(ConsistOf(metav1.OwnerReference{
				APIVersion: f9PodGroupGVK.GroupVersion().String(),
				Kind:       f9PodGroupGVK.Kind,
				Name:       f9PodGroup,
				UID:        podGroup.GetUID(),
			}))

			Expect(f.DeleteAndWait(ctx, podGroup)).To(Succeed())
			Expect(f.WaitForGone(ctx, configMap)).To(Succeed())
			Expect(f.DeleteNamespace(ctx, gangNamespace)).To(Succeed())

			By("a check fails on the faulty node, and the node-agent relays the fault with the status INFO")

			reportNamespace := f9CreatePrivilegedNamespace(ctx, f9ReportNamespace)
			f9CreateCheckAccount(ctx, reportNamespace)
			f9WaitForChecks(ctx, reportNamespace, []string{f9ReportCheck})

			DeferCleanup(f9SetFault, faultyNodeName, "")
			f9SetFault(ctx, faultyNodeName, f9FaultIncident)

			start := time.Now()
			f9CreateWorkload(ctx, reportNamespace, faultyNodeName, healthyNodeName)

			Eventually(ctx, func() ([]incidentv1alpha1.IncidentReport, error) {
				return f9RelayedReports(ctx, faultyNodeName, start)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(
					And(
						Not(BeEmpty()),
						HaveEach(HaveField("Spec.Status", incidentv1alpha1.ReportStatusInfo)),
					),
					"no check of a pod on the node %s reported: the scheduler can put the first pod of the workload on %s, "+
						"against its preference",
					faultyNodeName,
					healthyNodeName,
				)

			By("the pipeline does not act on the faulty node: no impact of the check, and no cordon")

			Consistently(ctx, func(g Gomega) {
				impact, err := f9ReportedImpact(ctx, faultyNodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(impact).To(BeNil())

				node, err := f.GetNode(ctx, faultyNodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(node.Spec.Unschedulable).To(BeFalse())
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			Expect(f.DeleteNamespace(ctx, reportNamespace)).To(Succeed())

			By("the operator binds the node-agent to the trusted Role, and turns off the INFO override")
			f9TrustChecks(ctx)

			By("the next failed check reaches the Incident of the faulty node through the node-agent")

			trustedNamespace := f9CreatePrivilegedNamespace(ctx, f9ReportNamespace)
			f9CreateCheckAccount(ctx, trustedNamespace)
			f9CreateWorkload(ctx, trustedNamespace, faultyNodeName, healthyNodeName)

			Eventually(ctx, func() (*incidentv1alpha1.Impact, error) {
				return f9ReportedImpact(ctx, faultyNodeName)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(
					And(
						Not(BeNil()),
						HaveField("Entity", BeEmpty()),
						HaveField("Resolved", false),
					),
					"no check of a pod on the node %s reported: the scheduler can put the first pod of the workload on %s, "+
						"against its preference",
					faultyNodeName,
					healthyNodeName,
				)

			By("the pipeline quarantines the faulty node, and drains the pod of the workload")
			f.WaitForCondition(
				ctx,
				faultyNodeName,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			f.WaitForCondition(
				ctx,
				faultyNodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)

			By("the one pod of the workload runs on the other worker, after its check passes")

			Eventually(ctx, func(g Gomega) {
				pods, err := f9WorkloadPods(ctx, trustedNamespace)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pods).To(ConsistOf(And(
					HaveField("Spec.NodeName", healthyNodeName),
					HaveField("Status.Phase", corev1.PodRunning),
					HaveField("Status.InitContainerStatuses", ConsistOf(And(
						HaveField("Name", f9ReportCheck),
						HaveField("State.Terminated.ExitCode", BeZero()),
					))),
				)))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(
					Succeed(),
					"the workload does not have exactly one pod, which runs on the node %s after its check passes",
					healthyNodeName,
				)
		})
})

// f9CreatePrivilegedNamespace creates a namespace of F9 with the Pod Security level privileged of the checks.
func f9CreatePrivilegedNamespace(ctx context.Context, name string) string {
	GinkgoHelper()

	namespaceName := createFlowNamespace(ctx, "f9", name)

	patch := client.RawPatch(
		types.MergePatchType,
		fmt.Appendf(nil, `{"metadata":{"labels":{%q:"privileged"}}}`, f9PodSecurityLabel),
	)
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespaceName}}
	Expect(f.Client.Patch(ctx, namespace, patch, client.FieldOwner(framework.FieldOwner))).To(Succeed())

	return namespaceName
}

// f9WaitForChecks waits until a dry run of a pod with a GPU in the namespace gets the checks of the webhook.
func f9WaitForChecks(ctx context.Context, namespace string, checks []string, mutate ...func(*corev1.Pod)) {
	GinkgoHelper()

	Eventually(ctx, func() ([]string, error) {
		return f9DryRunChecks(ctx, namespace, mutate...)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Equal(checks), "the kube-apiserver does not call the webhook for a pod of %s", namespace)
}

// f9DryRunChecks returns the init containers of a dry run of a pod with a GPU in the namespace, changed by mutate.
func f9DryRunChecks(ctx context.Context, namespace string, mutate ...func(*corev1.Pod)) ([]string, error) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-dry-run-", Namespace: namespace},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "pause",
				Image: framework.PauseImage,
				Resources: corev1.ResourceRequirements{
					Claims: []corev1.ResourceClaim{{Name: f9GPUClaim}},
				},
			}},
			ResourceClaims: []corev1.PodResourceClaim{{Name: f9GPUClaim, ResourceClaimTemplateName: ptr.To(f9GPUClaim)}},
		},
	}

	for _, change := range mutate {
		change(pod)
	}

	if err := f.Client.Create(ctx, pod, client.DryRunAll); err != nil {
		return nil, fmt.Errorf("failed to create a dry run of a pod: %w", err)
	}

	return f9InitContainerNames(pod), nil
}

// f9InitContainerNames returns the names of the init containers of the pod.
func f9InitContainerNames(pod *corev1.Pod) []string {
	var names []string
	for _, container := range pod.Spec.InitContainers {
		names = append(names, container.Name)
	}

	return names
}

// f9WithFabric gives the first container of the pod the workload variable and the volume mount of the fabric.
func f9WithFabric(pod *corev1.Pod) {
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name:         f9FabricVolume,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, corev1.EnvVar{Name: f9FabricVariable, Value: "e2e"})
	pod.Spec.Containers[0].VolumeMounts = append(
		pod.Spec.Containers[0].VolumeMounts,
		corev1.VolumeMount{Name: f9FabricVolume, MountPath: f9FabricPath},
	)
}

// f9WithPodGroup names f9PodGroup in the annotation f9PodGroupAnnotation of the pod.
func f9WithPodGroup(pod *corev1.Pod) {
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}

	pod.Annotations[f9PodGroupAnnotation] = f9PodGroup
}

// f9AllowPodGroups lets the preflight controller get the stand-in PodGroups until the flow ends.
func f9AllowPodGroups(ctx context.Context) {
	GinkgoHelper()

	resource, _ := meta.UnsafeGuessKindToResource(f9PodGroupGVK)
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name: "e2e-f9-" + resource.Resource,
			Labels: map[string]string{
				incidentv1alpha1.AggregateToPreflightLabel: incidentv1alpha1.AggregateToPreflightLabelValue,
			},
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{f9PodGroupGVK.Group},
			Resources: []string{resource.Resource},
			Verbs:     []string{"get"},
		}},
	}

	Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(Succeed())
	Expect(f.Client.Create(ctx, role.DeepCopy(), client.FieldOwner(framework.FieldOwner))).To(Succeed())

	DeferCleanup(func(ctx context.Context) {
		Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(Succeed())
	})

	user := fmt.Sprintf(
		"system:serviceaccount:%s:%s",
		sharedtypes.ReleaseNamespace,
		framework.ServiceAccountOf(sharedtypes.PreflightController),
	)

	Eventually(ctx, func(g Gomega) {
		review := &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user,
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Verb:     "get",
					Group:    f9PodGroupGVK.Group,
					Resource: resource.Resource,
				},
			},
		}
		g.Expect(f.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue(), "%s cannot get %s: %s", user, resource.Resource, review.Status.Reason)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())
}

// f9CreatePodGroup creates f9PodGroup in the namespace: a gang of minMember pods.
func f9CreatePodGroup(ctx context.Context, namespace string, minMember int) {
	GinkgoHelper()

	podGroup := &unstructured.Unstructured{}
	podGroup.SetGroupVersionKind(f9PodGroupGVK)
	podGroup.SetNamespace(namespace)
	podGroup.SetName(f9PodGroup)
	Expect(unstructured.SetNestedField(podGroup.Object, int64(minMember), "spec", "minMember")).To(Succeed())
	Expect(f.Client.Create(ctx, podGroup, client.FieldOwner(framework.FieldOwner))).To(Succeed())
}

// f9CreateCheckAccount creates f9CheckAccount in the namespace, with f9NodeReader until the flow ends.
func f9CreateCheckAccount(ctx context.Context, namespace string) {
	GinkgoHelper()

	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: f9CheckAccount, Namespace: namespace}}
	Expect(f.Client.Create(ctx, account)).To(Succeed())

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: namespace + "-" + f9CheckAccount},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     f9NodeReader,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      f9CheckAccount,
			Namespace: namespace,
		}},
	}
	Expect(f.Client.Create(ctx, binding)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(f.Client.Delete(ctx, binding))).To(Succeed())
	})
}

// f9TrustChecks binds the node-agent to f9TrustedRole and sets f9InfoOnlyFlag to false, until the flow ends.
func f9TrustChecks(ctx context.Context) {
	GinkgoHelper()

	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "e2e-f9-" + f9NodeAgent + "-" + f9TrustedRole,
			Namespace: sharedtypes.ReleaseNamespace,
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     f9TrustedRole,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      f9NodeAgent,
			Namespace: sharedtypes.ReleaseNamespace,
		}},
	}
	Expect(f.DeleteAndWait(ctx, binding.DeepCopy())).To(Succeed())
	Expect(f.Client.Create(ctx, binding, client.FieldOwner(framework.FieldOwner))).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(f.Client.Delete(ctx, binding))).To(Succeed())
	})

	DeferCleanup(f9SetInfoOnly, true)
	f9SetInfoOnly(ctx, false)
}

// f9SetInfoOnly sets f9InfoOnlyFlag of the node-agent, and waits until each node-agent pod runs with it.
func f9SetInfoOnly(ctx context.Context, infoOnly bool) {
	GinkgoHelper()

	daemonSets := f.Clientset.AppsV1().DaemonSets(sharedtypes.ReleaseNamespace)

	daemonSet, err := daemonSets.Get(ctx, f9NodeAgent, metav1.GetOptions{})
	Expect(err).NotTo(HaveOccurred())

	args := daemonSet.Spec.Template.Spec.Containers[0].Args
	flagIndex := -1

	for index, arg := range args {
		if strings.HasPrefix(arg, f9InfoOnlyFlag+"=") {
			flagIndex = index

			break
		}
	}

	Expect(flagIndex).NotTo(BeNumerically("<", 0), "the DaemonSet %s has no flag %s", f9NodeAgent, f9InfoOnlyFlag)

	path := fmt.Sprintf("/spec/template/spec/containers/0/args/%d", flagIndex)
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": path, "value": args[flagIndex]},
		{"op": "replace", "path": path, "value": fmt.Sprintf("%s=%t", f9InfoOnlyFlag, infoOnly)},
	})
	Expect(err).NotTo(HaveOccurred())

	_, err = daemonSets.Patch(
		ctx,
		f9NodeAgent,
		types.JSONPatchType,
		patch,
		metav1.PatchOptions{FieldManager: framework.FieldOwner},
	)
	Expect(err).NotTo(HaveOccurred())

	Eventually(ctx, func(g Gomega) {
		daemonSet, err := daemonSets.Get(ctx, f9NodeAgent, metav1.GetOptions{})
		g.Expect(err).NotTo(HaveOccurred())

		status := daemonSet.Status
		g.Expect(status.ObservedGeneration).To(BeNumerically(">=", daemonSet.Generation))
		g.Expect(status.UpdatedNumberScheduled).To(Equal(status.DesiredNumberScheduled))
		g.Expect(status.NumberAvailable).To(Equal(status.DesiredNumberScheduled))
		g.Expect(status.NumberUnavailable).To(BeZero())
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "the rollout of the DaemonSet %s with %s=%t", f9NodeAgent, f9InfoOnlyFlag, infoOnly)
}

// f9RelayedReports returns the IncidentReports of f9Reason that the node-agent relayed for the node since the time.
func f9RelayedReports(
	ctx context.Context,
	nodeName string,
	since time.Time,
) ([]incidentv1alpha1.IncidentReport, error) {
	all, err := framework.ListReports(ctx, f.ReportsClient)
	if err != nil {
		return nil, fmt.Errorf("failed to list the reports of the node %s: %w", nodeName, err)
	}

	var reports []incidentv1alpha1.IncidentReport

	for _, report := range all {
		isRelayedFault := report.Spec.Node == nodeName && report.Spec.Agent == f9RelayAgent &&
			report.Spec.Reason == f9Reason
		isSince := !report.CreationTimestamp.Time.Before(since.Truncate(time.Second))

		if isRelayedFault && isSince {
			reports = append(reports, report)
		}
	}

	return reports, nil
}

// f9SetFault sets the annotation f9FaultAnnotation of the node to value, or removes it for an empty value.
func f9SetFault(ctx context.Context, nodeName, value string) {
	GinkgoHelper()

	Expect(f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
		if value == "" {
			delete(node.Annotations, f9FaultAnnotation)

			return
		}

		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}

		node.Annotations[f9FaultAnnotation] = value
	})).To(Succeed())
}

// f9HostnameTerm returns the node selector term of the nodes with the names.
func f9HostnameTerm(nodeNames ...string) corev1.NodeSelectorTerm {
	return corev1.NodeSelectorTerm{
		MatchExpressions: []corev1.NodeSelectorRequirement{{
			Key:      corev1.LabelHostname,
			Operator: corev1.NodeSelectorOpIn,
			Values:   nodeNames,
		}},
	}
}

// f9CreateWorkload creates the Deployment f9Workload: one pod with a GPU on one of two nodes, which prefers the first.
func f9CreateWorkload(ctx context.Context, namespace, preferredNodeName, otherNodeName string) {
	GinkgoHelper()

	claimName := f.CreateGPUClaimTemplate(ctx, namespace)
	labels := map[string]string{"app": f9Workload}

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: f9Workload, Namespace: namespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName:            f9CheckAccount,
					TerminationGracePeriodSeconds: ptr.To[int64](1),
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{f9HostnameTerm(preferredNodeName, otherNodeName)},
							},
							PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
								Weight:     100,
								Preference: f9HostnameTerm(preferredNodeName),
							}},
						},
					},
					ResourceClaims: []corev1.PodResourceClaim{{Name: claimName, ResourceClaimTemplateName: ptr.To(claimName)}},
					Containers: []corev1.Container{{
						Name:  "pause",
						Image: framework.PauseImage,
						Resources: corev1.ResourceRequirements{
							Claims: []corev1.ResourceClaim{{Name: claimName}},
						},
					}},
				},
			},
		},
	}
	Expect(f.Client.Create(ctx, deployment)).To(Succeed())
}

// f9WorkloadPods returns the pods of the Deployment f9Workload in the namespace.
func f9WorkloadPods(ctx context.Context, namespace string) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}

	err := f.Client.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels{"app": f9Workload})
	if err != nil {
		return nil, fmt.Errorf("failed to list the pods of the Deployment %s: %w", f9Workload, err)
	}

	return pods.Items, nil
}

// f9ReportedImpact returns the impact of f9Reason of the node-agent in the Incident of the node, or nil.
func f9ReportedImpact(ctx context.Context, nodeName string) (*incidentv1alpha1.Impact, error) {
	incident, err := f.GetIncident(ctx, nodeName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}

		return nil, fmt.Errorf("failed to find the impact of the check: %w", err)
	}

	for _, entry := range incident.Spec.Incidents {
		for i := range entry.Impact {
			impact := &entry.Impact[i]
			if impact.Agent == f9RelayAgent && impact.Reason == f9Reason {
				return impact, nil
			}
		}
	}

	return nil, nil
}
