//go:build e2e

package preflight

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The names of the specs.
const (
	// preflightPrefix is the prefix of the namespaces that the Preflight rule of the specs selects.
	preflightPrefix = "e2e-preflight"
	// otherPrefix is the prefix of a namespace that no Preflight rule selects.
	otherPrefix = "e2e-other"
	// inheritCheck is the stand-in check that copies the workload variables and mounts of its glob lists.
	inheritCheck = "e2e-check-inherit"
	// plainCheck is the stand-in check with no glob list.
	plainCheck = "e2e-check-plain"
	// fabricVariable is the workload variable that inheritCheck copies.
	fabricVariable = "E2E_FABRIC_MODE"
	// fabricVolume is the workload volume, whose mount inheritCheck copies.
	fabricVolume = "e2e-fabric"
	// fabricPath is the path of the mount of fabricVolume.
	fabricPath = "/e2e-fabric"
	// checkImage is the image of the stand-in checks. A real node pulls it from Docker Hub once.
	checkImage = "busybox:1.36"
	// webhookConfiguration is the MutatingWebhookConfiguration of the chart, whose entry the apiserver writes.
	webhookConfiguration = framework.Namespace + "-preflight"
	// gpuClaim is the claim of a GPU of a dry run, with the ResourceClaimTemplate of [framework.Framework.CreateGPUPods].
	gpuClaim = "gpu"
	// podSecurityLabel is the label of the Pod Security level of a namespace, which the kube-apiserver enforces.
	podSecurityLabel = "pod-security.kubernetes.io/enforce"
)

// checkScript writes the node of the check, the variable fabricVariable and the mount fabricPath to its message.
const checkScript = `echo -n "${NODE_NAME}/${E2E_FABRIC_MODE}/$(test -d /e2e-fabric && echo mounted)" ` +
	`> /dev/termination-log`

// checkTest returns a ValidationTest whose Pod template runs the stand-in check name, with the glob lists.
func checkTest(name string, envPatterns, volumeMountPatterns []string) *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	raw, err := json.Marshal(map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"spec": map[string]any{
			"containers": []any{map[string]any{
				"name":    name,
				"image":   checkImage,
				"command": []any{"sh", "-c", checkScript},
			}},
		},
	})
	Expect(err).NotTo(HaveOccurred())

	return &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.ValidationTestSpec{
			Template:            &runtime.RawExtension{Raw: raw},
			EnvPatterns:         envPatterns,
			VolumeMountPatterns: volumeMountPatterns,
		},
	}
}

// preflightPolicy returns the LifecyclePolicy of the specs: the stand-in checks of the tests, for a pod with a claim.
func preflightPolicy(tests ...string) *incidentv1alpha1.LifecyclePolicy {
	rule := incidentv1alpha1.LifecycleRule{
		Name:    "gpu-pods",
		Trigger: incidentv1alpha1.LifecycleTriggerPreflight,
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{{
				Kind:       incidentv1alpha1.RuleKindPod,
				Namespace:  preflightPrefix + "-*",
				Expression: "has(pod.spec.resourceClaims)",
			}},
		},
	}

	for _, test := range tests {
		rule.Tests = append(rule.Tests, incidentv1alpha1.ValidationTestReference{Name: test})
	}

	return &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-preflight"},
		Spec:       incidentv1alpha1.LifecyclePolicySpec{Rules: []incidentv1alpha1.LifecycleRule{rule}},
	}
}

// withFabric gives the first container of the pod the workload variable and the volume mount of the fabric.
func withFabric(pod *corev1.Pod) {
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name:         fabricVolume,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
	pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, corev1.EnvVar{Name: fabricVariable, Value: "e2e"})
	pod.Spec.Containers[0].VolumeMounts = append(
		pod.Spec.Containers[0].VolumeMounts,
		corev1.VolumeMount{Name: fabricVolume, MountPath: fabricPath},
	)
}

// dryRunChecks returns the init containers of a dry run of a pod with a GPU claim in the namespace, changed by mutate.
func dryRunChecks(ctx context.Context, namespace string, mutate ...func(*corev1.Pod)) ([]string, error) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-dry-run-", Namespace: namespace},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "pause",
				Image: framework.PauseImage,
				Resources: corev1.ResourceRequirements{
					Claims: []corev1.ResourceClaim{{Name: gpuClaim}},
				},
			}},
			ResourceClaims: []corev1.PodResourceClaim{{Name: gpuClaim, ResourceClaimTemplateName: ptr.To(gpuClaim)}},
		},
	}

	for _, change := range mutate {
		change(pod)
	}

	if err := f.Client.Create(ctx, pod, client.DryRunAll); err != nil {
		return nil, fmt.Errorf("failed to create a dry run of a pod: %w", err)
	}

	return initContainerNames(pod), nil
}

// initContainerNames returns the names of the init containers of the pod.
func initContainerNames(pod *corev1.Pod) []string {
	var names []string
	for _, container := range pod.Spec.InitContainers {
		names = append(names, container.Name)
	}

	return names
}

// breakWebhook points the entry of the webhook at a Service that does not exist, until the apiserver writes it again.
func breakWebhook(ctx context.Context) {
	GinkgoHelper()

	patch := client.RawPatch(
		types.JSONPatchType,
		[]byte(`[{"op":"replace","path":"/webhooks/0/clientConfig/service/name","value":"e2e-absent"}]`),
	)
	configuration := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: webhookConfiguration},
	}
	Expect(f.Client.Patch(ctx, configuration, patch, client.FieldOwner(framework.FieldOwner))).To(Succeed())
}

// restoreWebhook restarts the apiserver, and waits until its write of the entry points at the Service apiserver.
func restoreWebhook(ctx context.Context) {
	GinkgoHelper()

	Expect(f.RestartControllers(ctx, framework.APIServer)).To(Succeed())

	Eventually(ctx, func(g Gomega) {
		configuration := &admissionregistrationv1.MutatingWebhookConfiguration{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: webhookConfiguration}, configuration)).To(Succeed())
		g.Expect(configuration.Webhooks).To(ConsistOf(HaveField("ClientConfig.Service.Name", framework.APIServer)))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())
}

// createPrivilegedNamespace creates a namespace of the prefix with the Pod Security level privileged of preflight.
func createPrivilegedNamespace(ctx context.Context, prefix string) string {
	GinkgoHelper()

	name := f.CreateNamespace(ctx, prefix)

	patch := client.RawPatch(
		types.MergePatchType,
		[]byte(fmt.Sprintf(`{"metadata":{"labels":{%q:"privileged"}}}`, podSecurityLabel)),
	)
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(f.Client.Patch(ctx, namespace, patch, client.FieldOwner(framework.FieldOwner))).To(Succeed())

	return name
}

// The names of the specs of the reports.
const (
	// reportCheck is the stand-in check that reports the incident in the annotation faultAnnotation of its node.
	reportCheck = "e2e-check-report"
	// checkAccount is the service account of the workload of the reports, which lets its check read its node.
	checkAccount = "e2e-check"
	// faultAnnotation is the node annotation with the incident that reportCheck reports, as JSON.
	faultAnnotation = framework.TestLabelPrefix + "preflight-incident"
	// faultReason is the reason of the incident of faultAnnotation.
	faultReason = "E2EPreflightCheckFailed"
	// healthCheckClient is the DaemonSet of the health check client, whose image runs reportCheck.
	healthCheckClient = "health-check-client"
	// nodeReader is the ClusterRole of the health check client, which reads the Nodes.
	nodeReader = "health-check-client"
	// workload is the Deployment of the reports: one pod with a GPU, which prefers the faulty node.
	workload = "e2e-workload"
	// nodeAgent is the DaemonSet and the ServiceAccount of the node-agent, whose incident relay gets the reports.
	nodeAgent = "node-agent"
	// relayAgent is the agent of the reports that the node-agent relays.
	relayAgent = framework.Namespace + "/" + nodeAgent
	// infoOnlyFlag is the flag of the node-agent that relays each incident with the status INFO.
	infoOnlyFlag = "--incident-relay-info-only"
	// trustedRole is the Role of the chart that lets the node-agent relay the incidents of its node with each status.
	trustedRole = "reporter-incidents-all"
)

// faultIncident is the incident of faultAnnotation: a critical fault of the node, with a reboot.
var faultIncident = fmt.Sprintf(
	`{"reason":%q,"status":"CRITICAL","remediationLadder":[{"scope":"NODE",`+
		`"suggestedAction":%q}]}`,
	faultReason,
	framework.DefaultAction,
)

// healthCheckImage returns the image of the DaemonSet of the health check client.
func healthCheckImage(ctx context.Context) string {
	GinkgoHelper()

	daemonSet, err := f.Clientset.AppsV1().
		DaemonSets(framework.Namespace).
		Get(ctx, healthCheckClient, metav1.GetOptions{})
	Expect(err).NotTo(HaveOccurred(), "no DaemonSet of the health check client")

	return daemonSet.Spec.Template.Spec.Containers[0].Image
}

// reportTest returns the ValidationTest of reportCheck: the health check client of the image, with --once.
func reportTest(image string) *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	raw, err := json.Marshal(map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"spec": map[string]any{
			"containers": []any{map[string]any{
				"name":    reportCheck,
				"image":   image,
				"command": []any{"/health-check-client"},
				"args": []any{
					"--once",
					"--annotation=" + faultAnnotation,
					"--address=$(" + incidentv1alpha1.PreflightAddressVariable + ")",
				},
			}},
		},
	})
	Expect(err).NotTo(HaveOccurred())

	return &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: reportCheck},
		Spec:       incidentv1alpha1.ValidationTestSpec{Template: &runtime.RawExtension{Raw: raw}},
	}
}

// faultPolicy returns the PipelinePolicy of the reports: a fault of faultReason cordons the node and drains namespace.
func faultPolicy(namespace string) *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-preflight"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "preflight-faults",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: fmt.Sprintf("incident.impact.exists(i, i.reason == '%s')", faultReason),
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantineSection{Enabled: true, Cordon: &incidentv1alpha1.Cordon{}},
				Drain: &incidentv1alpha1.DrainSection{
					Enabled: true,
					Policies: []incidentv1alpha1.PodPolicy{{
						Namespaces: []string{namespace},
						Mode:       incidentv1alpha1.DrainModeEvict,
					}},
				},
			}},
		},
	}
}

// createCheckAccount creates checkAccount in the namespace, with nodeReader until the spec ends.
func createCheckAccount(ctx context.Context, namespace string) {
	GinkgoHelper()

	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: checkAccount, Namespace: namespace}}
	Expect(f.Client.Create(ctx, account)).To(Succeed())

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: namespace + "-" + checkAccount},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     nodeReader,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      checkAccount,
			Namespace: namespace,
		}},
	}
	Expect(f.Client.Create(ctx, binding)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(f.Client.Delete(ctx, binding))).To(Succeed())
	})
}

// trustChecks binds the node-agent to trustedRole and sets infoOnlyFlag to false, until the spec ends.
func trustChecks(ctx context.Context) {
	GinkgoHelper()

	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-" + nodeAgent + "-" + trustedRole, Namespace: framework.Namespace},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     trustedRole,
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      nodeAgent,
			Namespace: framework.Namespace,
		}},
	}
	Expect(f.DeleteAndWait(ctx, binding.DeepCopy())).To(Succeed())
	Expect(f.Client.Create(ctx, binding, client.FieldOwner(framework.FieldOwner))).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(f.Client.Delete(ctx, binding))).To(Succeed())
	})

	setInfoOnly(ctx, false)
	DeferCleanup(setInfoOnly, true)
}

// setInfoOnly sets infoOnlyFlag of the node-agent, and waits until each node-agent pod runs with it.
func setInfoOnly(ctx context.Context, infoOnly bool) {
	GinkgoHelper()

	daemonSets := f.Clientset.AppsV1().DaemonSets(framework.Namespace)

	daemonSet, err := daemonSets.Get(ctx, nodeAgent, metav1.GetOptions{})
	Expect(err).NotTo(HaveOccurred())

	args := daemonSet.Spec.Template.Spec.Containers[0].Args
	flagIndex := -1

	for index, arg := range args {
		if strings.HasPrefix(arg, infoOnlyFlag+"=") {
			flagIndex = index

			break
		}
	}

	Expect(flagIndex).NotTo(BeNumerically("<", 0), "the DaemonSet %s has no flag %s", nodeAgent, infoOnlyFlag)

	path := fmt.Sprintf("/spec/template/spec/containers/0/args/%d", flagIndex)
	patch, err := json.Marshal([]map[string]any{
		{"op": "test", "path": path, "value": args[flagIndex]},
		{"op": "replace", "path": path, "value": fmt.Sprintf("%s=%t", infoOnlyFlag, infoOnly)},
	})
	Expect(err).NotTo(HaveOccurred())

	_, err = daemonSets.Patch(
		ctx,
		nodeAgent,
		types.JSONPatchType,
		patch,
		metav1.PatchOptions{FieldManager: framework.FieldOwner},
	)
	Expect(err).NotTo(HaveOccurred())

	Eventually(ctx, func(g Gomega) {
		daemonSet, err := daemonSets.Get(ctx, nodeAgent, metav1.GetOptions{})
		g.Expect(err).NotTo(HaveOccurred())

		status := daemonSet.Status
		g.Expect(status.ObservedGeneration).To(BeNumerically(">=", daemonSet.Generation))
		g.Expect(status.UpdatedNumberScheduled).To(Equal(status.DesiredNumberScheduled))
		g.Expect(status.NumberAvailable).To(Equal(status.DesiredNumberScheduled))
		g.Expect(status.NumberUnavailable).To(BeZero())
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "the rollout of the DaemonSet %s with %s=%t", nodeAgent, infoOnlyFlag, infoOnly)
}

// relayedReports returns the IncidentReports of faultReason that the node-agent relayed for the node since the time.
func relayedReports(ctx context.Context, nodeName string, since time.Time) ([]incidentv1alpha1.IncidentReport, error) {
	list := &incidentv1alpha1.IncidentReportList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the IncidentReports: %w", err)
	}

	var reports []incidentv1alpha1.IncidentReport

	for _, report := range list.Items {
		isRelayedFault := report.Spec.Node == nodeName && report.Spec.Agent == relayAgent && report.Spec.Reason == faultReason
		isSince := !report.CreationTimestamp.Time.Before(since.Truncate(time.Second))

		if isRelayedFault && isSince {
			reports = append(reports, report)
		}
	}

	return reports, nil
}

// setFault sets the annotation faultAnnotation of the node to value, or removes it for an empty value.
func setFault(ctx context.Context, nodeName, value string) {
	GinkgoHelper()

	Expect(f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
		if value == "" {
			delete(node.Annotations, faultAnnotation)

			return
		}

		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}

		node.Annotations[faultAnnotation] = value
	})).To(Succeed())
}

// hostnameTerm returns the node selector term of the nodes with the names.
func hostnameTerm(nodeNames ...string) corev1.NodeSelectorTerm {
	return corev1.NodeSelectorTerm{
		MatchExpressions: []corev1.NodeSelectorRequirement{{
			Key:      corev1.LabelHostname,
			Operator: corev1.NodeSelectorOpIn,
			Values:   nodeNames,
		}},
	}
}

// createWorkload creates the Deployment workload: one pod with a GPU on one of the two nodes, which prefers preferred.
func createWorkload(ctx context.Context, namespace, preferredNodeName, otherNodeName string) {
	GinkgoHelper()

	claimName := f.CreateGPUClaimTemplate(ctx, namespace)
	labels := map[string]string{"app": workload}

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: workload, Namespace: namespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName:            checkAccount,
					TerminationGracePeriodSeconds: ptr.To[int64](1),
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{hostnameTerm(preferredNodeName, otherNodeName)},
							},
							PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
								Weight:     100,
								Preference: hostnameTerm(preferredNodeName),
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

// workloadPods returns the pods of the Deployment workload in the namespace.
func workloadPods(ctx context.Context, namespace string) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}

	err := f.Client.List(ctx, pods, client.InNamespace(namespace), client.MatchingLabels{"app": workload})
	if err != nil {
		return nil, fmt.Errorf("failed to list the pods of the Deployment %s: %w", workload, err)
	}

	return pods.Items, nil
}

// reportedImpact returns the impact of faultReason of the agent in the Incident of the node, or nil.
func reportedImpact(ctx context.Context, nodeName, agent string) (*incidentv1alpha1.Impact, error) {
	incident, err := f.GetIncident(ctx, nodeName)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to find the impact of the check: %w", err)
	}

	for _, entry := range incident.Spec.Incidents {
		for i := range entry.Impact {
			impact := &entry.Impact[i]
			if impact.Agent == agent && impact.Reason == faultReason {
				return impact, nil
			}
		}
	}

	return nil, nil
}

// The names of the specs of the gangs.
const (
	// gangPrefix is the prefix of the namespaces that the gang rule of the specs selects.
	gangPrefix = "e2e-gang"
	// gangCheck is the stand-in check that waits for the peers of its gang.
	gangCheck = "e2e-check-gang"
	// gangScheduler is the name of the stand-in scheduler of the gang rule: the start of the IDs of its gangs.
	gangScheduler = "e2e"
	// podGroupAnnotation names the PodGroup of a pod.
	podGroupAnnotation = framework.TestLabelPrefix + "pod-group"
	// aggregateToPreflight is the label of the ClusterRoles that the chart aggregates for the reads of the PodGroups.
	aggregateToPreflight = "accelerator-health.node.x-k8s.io/aggregate-to-preflight"
)

// podGroupGVK is the kind of the stand-in PodGroup, which has the size of its gang in spec.minMember.
var podGroupGVK = schema.GroupVersionKind{
	Group:   "e2e.accelerator-health.node.x-k8s.io",
	Version: "v1alpha1",
	Kind:    "PodGroup",
}

// gangScript waits for the size and the peers of the gang ConfigMap, and writes the size and the rank.
const gangScript = `dir="${GANG_CONFIG_DIR}"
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

// gangTest returns the ValidationTest of gangCheck.
func gangTest() *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	raw, err := json.Marshal(map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"spec": map[string]any{
			"containers": []any{map[string]any{
				"name":    gangCheck,
				"image":   checkImage,
				"command": []any{"sh", "-c", gangScript},
			}},
		},
	})
	Expect(err).NotTo(HaveOccurred())

	return &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: gangCheck},
		Spec:       incidentv1alpha1.ValidationTestSpec{Template: &runtime.RawExtension{Raw: raw}},
	}
}

// gangPolicy returns the LifecyclePolicy of the gangs of the stand-in PodGroups in the namespaces of gangPrefix.
func gangPolicy() *incidentv1alpha1.LifecyclePolicy {
	resource, _ := meta.UnsafeGuessKindToResource(podGroupGVK)

	return &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-preflight-gangs"},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{{
				Name:    "gangs",
				Trigger: incidentv1alpha1.LifecycleTriggerPreflight,
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindPod,
						Namespace:  gangPrefix + "-*",
						Expression: "has(pod.spec.resourceClaims)",
					}},
				},
				Tests: []incidentv1alpha1.ValidationTestReference{{Name: gangCheck}},
				GangDiscovery: &incidentv1alpha1.GangDiscovery{
					Type:           incidentv1alpha1.GangDiscoveryPodGroup,
					Timeout:        metav1.Duration{Duration: 10 * time.Minute},
					Name:           gangScheduler,
					AnnotationKeys: []string{podGroupAnnotation},
					PodGroupGVR: &incidentv1alpha1.GroupVersionResource{
						Group:    podGroupGVK.Group,
						Version:  podGroupGVK.Version,
						Resource: resource.Resource,
					},
					MinCountExpr: "podGroup.spec.minMember",
				},
			}},
		},
	}
}

// allowPodGroups lets the preflight controller get the stand-in PodGroups, for the spec container.
func allowPodGroups(ctx context.Context) {
	GinkgoHelper()

	resource, _ := meta.UnsafeGuessKindToResource(podGroupGVK)
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "e2e-preflight-" + resource.Resource,
			Labels: map[string]string{aggregateToPreflight: "true"},
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{podGroupGVK.Group},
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
		framework.Namespace,
		framework.ServiceAccountOf(framework.Preflight),
	)

	Eventually(ctx, func(g Gomega) {
		review := &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user,
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Verb:     "get",
					Group:    podGroupGVK.Group,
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

// createPodGroup creates the stand-in PodGroup name of the namespace, a gang of minMember pods.
func createPodGroup(ctx context.Context, namespace, name string, minMember int) {
	GinkgoHelper()

	podGroup := &unstructured.Unstructured{}
	podGroup.SetGroupVersionKind(podGroupGVK)
	podGroup.SetNamespace(namespace)
	podGroup.SetName(name)
	Expect(unstructured.SetNestedField(podGroup.Object, int64(minMember), "spec", "minMember")).To(Succeed())
	Expect(f.Client.Create(ctx, podGroup, client.FieldOwner(framework.FieldOwner))).To(Succeed())
}

// withPodGroup returns a change of a pod that names the PodGroup in podGroupAnnotation.
func withPodGroup(name string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}

		pod.Annotations[podGroupAnnotation] = name
	}
}

// gangConfigMapOf returns the gang ConfigMap of the gang volume of the pod, with its name and its namespace only.
func gangConfigMapOf(ctx context.Context, namespace, name string) *corev1.ConfigMap {
	GinkgoHelper()

	pod, err := f.GetPod(ctx, namespace, name)
	Expect(err).NotTo(HaveOccurred())

	configMapName := healthcache.GangConfigMap(pod)
	Expect(configMapName).NotTo(BeEmpty(), "the pod %s/%s has no gang volume with a ConfigMap", namespace, name)

	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: configMapName}}
}
