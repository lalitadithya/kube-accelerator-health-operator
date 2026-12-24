package app_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

// preflightEntryCheck is the check of /readyz that waits for the entry of the preflight webhook.
const preflightEntryCheck = "preflight-webhook-entry"

// The names of the specs of the preflight webhook.
const (
	// preflightWebhook is the name of the webhook of the entry template, as in the chart.
	preflightWebhook = "preflight.accelerator-health.node.x-k8s.io"
	// gpuResource is the extended resource of the pods of the specs.
	gpuResource = "example.com/gpu"
	// chartLabel is a label of the webhook configuration that the chart creates, and that the apiserver keeps.
	chartLabel = "app.kubernetes.io/managed-by"
	// preflightTimeout is the longest wait of a spec, because Eventually with a context has no default timeout.
	preflightTimeout = 30 * time.Second
	// podAccount is the service account of the pods: envtest has no ServiceAccount admission, which sets it in a cluster.
	podAccount = "default"
	// costlyLabel is the label of the pods that the costly Preflight rule evaluates.
	costlyLabel = "example.com/costly"
	// costlyExpression is a Pod rule whose cost grows with the square of the variables of a container.
	costlyExpression = "has(pod.metadata.labels) && '" + costlyLabel + "' in pod.metadata.labels && " +
		"pod.spec.containers.exists(c, has(c.env) && c.env.exists(a, c.env.exists(b, a.name == b.value)))"
)

// diagTestFile is the YAML of a test with a check, a volume, a pull secret and glob lists; its verb adds pod fields.
const diagTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: dcgm-diag
spec:
  template:
    apiVersion: v1
    kind: Pod
    spec:
      %s
      containers:
      - name: diag
        image: diag:1.0
        env:
        - name: NCCL_DEBUG
          value: WARN
        volumeMounts:
        - name: dshm
          mountPath: /dev/shm
        - name: fabric
          mountPath: /opt/fabric
      volumes:
      - name: dshm
        emptyDir:
          medium: Memory
      imagePullSecrets:
      - name: diag-pull
  envPatterns:
  - NCCL_*
  volumeMountPatterns:
  - host-*
`

// loopbackTestFile is the YAML of a ValidationTest with one check and no glob list. Its verb names the check.
const loopbackTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: nccl-loopback
spec:
  template:
    apiVersion: v1
    kind: Pod
    spec:
      containers:
      - name: %s
        image: loopback:1.0
`

// The other ValidationTests of the start refusals.
const (
	// jobTestFile is the YAML of a ValidationTest with a Job template.
	jobTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: dcgm-diag
spec:
  template:
    apiVersion: batch/v1
    kind: Job
    spec:
      template:
        spec:
          containers:
          - name: diag
            image: diag:1.0
`
	// pluginTestFile is the YAML of a ValidationTest of a plugin.
	pluginTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: dcgm-diag
spec:
  plugin: gpu.example.com
`
	// badGlobTestFile is the YAML of a ValidationTest with a glob pattern that does not parse.
	badGlobTestFile = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: ValidationTest
metadata:
  name: nccl-loopback
spec:
  template:
    apiVersion: v1
    kind: Pod
    spec:
      containers:
      - name: loopback
        image: loopback:1.0
  envPatterns:
  - NCCL_[
`
)

// preflightTemplate returns the entry template of the chart for the webhook at url, with the CA of the specs.
func preflightTemplate(url string) *admissionregistrationv1.MutatingWebhookConfiguration {
	return &admissionregistrationv1.MutatingWebhookConfiguration{
		TypeMeta: metav1.TypeMeta{
			APIVersion: admissionregistrationv1.SchemeGroupVersion.String(),
			Kind:       "MutatingWebhookConfiguration",
		},
		ObjectMeta: metav1.ObjectMeta{Name: apiservertesting.PreflightConfiguration},
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name:         preflightWebhook,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: readCA()},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
				Rule: admissionregistrationv1.Rule{
					APIGroups:   []string{""},
					APIVersions: []string{"v1"},
					Resources:   []string{"pods"},
					Scope:       ptr.To(admissionregistrationv1.NamespacedScope),
				},
			}},
			NamespaceSelector: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key:      corev1.LabelMetadataName,
					Operator: metav1.LabelSelectorOpNotIn,
					Values:   []string{metav1.NamespaceSystem, metav1.NamespacePublic, corev1.NamespaceNodeLease},
				}},
			},
			FailurePolicy:           ptr.To(admissionregistrationv1.Fail),
			SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
			MatchPolicy:             ptr.To(admissionregistrationv1.Equivalent),
			TimeoutSeconds:          ptr.To[int32](10),
			AdmissionReviewVersions: []string{"v1"},
		}},
	}
}

// readCA returns the CA bundle that the clients of the specs trust: the self-signed certificate of the apiservers.
func readCA() []byte {
	return []byte(strings.TrimSpace(string(admin.CAData)) + "\n")
}

// testFolder writes each test file to one folder, as a mounted ConfigMap, and returns the folder.
func testFolder(files ...string) string {
	GinkgoHelper()

	dir := GinkgoT().TempDir()

	for _, content := range files {
		file, err := os.CreateTemp(dir, "test-*.yaml")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(file.Close)

		_, err = file.WriteString(content)
		Expect(err).NotTo(HaveOccurred())
	}

	return dir
}

// podRule returns a Pod rule of the namespace glob with expression.
func podRule(namespace, expression string) incidentv1alpha1.Rule {
	return incidentv1alpha1.Rule{
		Kind:       incidentv1alpha1.RuleKindPod,
		Namespace:  namespace,
		Expression: expression,
	}
}

// preflightRule returns a Preflight rule with name and priority that runs the tests on the pods of match.
func preflightRule(
	name string,
	priority int32,
	match incidentv1alpha1.Match,
	tests ...string,
) incidentv1alpha1.LifecycleRule {
	rule := incidentv1alpha1.LifecycleRule{
		Name:     name,
		Priority: priority,
		Trigger:  incidentv1alpha1.LifecycleTriggerPreflight,
		Match:    match,
	}

	for _, test := range tests {
		rule.Tests = append(rule.Tests, incidentv1alpha1.ValidationTestReference{Name: test})
	}

	return rule
}

// checksRule returns the Preflight rule checks of each namespace with the Pod expression, which runs the tests.
func checksRule(expression string, tests ...string) incidentv1alpha1.LifecycleRule {
	match := incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{podRule("", expression)}}

	return preflightRule("checks", 0, match, tests...)
}

// createLifecyclePolicy creates a LifecyclePolicy with name and rules until the container of the spec ends.
func createLifecyclePolicy(ctx context.Context, name string, rules ...incidentv1alpha1.LifecycleRule) {
	GinkgoHelper()

	policy := &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       incidentv1alpha1.LifecyclePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})
}

// createNamespaces creates the namespaces until the container of the spec ends.
func createNamespaces(ctx context.Context, names ...string) {
	GinkgoHelper()

	for _, name := range names {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(env.Client.Create(ctx, namespace)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, namespace))).To(Succeed())
		})
	}
}

// createChartConfiguration creates the webhook configuration of the chart, with no entry, until the container ends.
func createChartConfiguration(ctx context.Context) {
	GinkgoHelper()

	configuration := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:   apiservertesting.PreflightConfiguration,
			Labels: map[string]string{chartLabel: "Helm"},
		},
	}
	Expect(env.Client.Create(ctx, configuration)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configuration))).To(Succeed())
	})
}

// chartConfiguration reads the webhook configuration of the chart.
func chartConfiguration(ctx context.Context) (*admissionregistrationv1.MutatingWebhookConfiguration, error) {
	configuration := &admissionregistrationv1.MutatingWebhookConfiguration{}
	err := env.Client.Get(ctx, client.ObjectKey{Name: apiservertesting.PreflightConfiguration}, configuration)

	return configuration, err
}

// startPreflightServer starts a whole apiserver with the entry template of the chart and the tests of the folders.
func startPreflightServer(ctx context.Context, dirs ...string) *apiservertesting.TestServer {
	GinkgoHelper()

	var flags []string
	if len(dirs) > 0 {
		flags = append(flags, "--validation-test-dirs="+strings.Join(dirs, ","))
	}

	options := apiservertesting.Options{Full: true, PreflightTemplate: preflightTemplate}

	testServer, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, options, flags...)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(testServer.Stop)

	return testServer
}

// devicePod returns a pod of the namespace with the containers, the GPUs in the first container, and an account.
func devicePod(namespace string, gpus int64, containers ...corev1.Container) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "train-", Namespace: namespace},
		Spec:       corev1.PodSpec{ServiceAccountName: podAccount, Containers: containers},
	}

	if len(pod.Spec.Containers) == 0 {
		pod.Spec.Containers = []corev1.Container{{Name: "train", Image: "train:1.0"}}
	}

	if gpus > 0 {
		pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			gpuResource: *resource.NewQuantity(gpus, resource.DecimalSI),
		}
	}

	return pod
}

// createPod creates the pod until the container of the spec ends, and returns the error of the API server.
func createPod(ctx context.Context, pod *corev1.Pod) error {
	err := env.Client.Create(ctx, pod)
	if err == nil {
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)))).To(Succeed())
		})
	}

	return err
}

// probeConfig returns the configuration of an anonymous client of the health checks of the apiserver.
func probeConfig(testServer *apiservertesting.TestServer) *rest.Config {
	return &rest.Config{
		Host:            testServer.URL,
		Timeout:         10 * time.Second,
		TLSClientConfig: rest.TLSClientConfig{CAData: testServer.CA},
	}
}

// expectReady waits until /readyz of the apiserver answers 200.
func expectReady(ctx context.Context, testServer *apiservertesting.TestServer) {
	GinkgoHelper()

	probe := probeConfig(testServer)

	readyzCode := func() int {
		code, _ := tryGet(ctx, probe, "/readyz", "")

		return code
	}

	Eventually(ctx, readyzCode).
		WithTimeout(preflightTimeout).
		Should(Equal(http.StatusOK))
}

// initContainerNames returns the names of the init containers of the pod.
func initContainerNames(pod *corev1.Pod) []string {
	var names []string
	for _, container := range pod.Spec.InitContainers {
		names = append(names, container.Name)
	}

	return names
}

// relayVolume returns the hostPath volume of the folder of the socket of the incident relay of the checks of a pod.
func relayVolume() corev1.Volume {
	return corev1.Volume{
		Name: incidentv1alpha1.PreflightVolumeName,
		VolumeSource: corev1.VolumeSource{
			HostPath: &corev1.HostPathVolumeSource{
				Path: filepath.Dir(apiservertesting.IncidentRelaySocket),
				Type: ptr.To(corev1.HostPathDirectoryOrCreate),
			},
		},
	}
}

// fieldRefVariable returns the environment variable name with the value of the pod field path.
func fieldRefVariable(name, path string) corev1.EnvVar {
	return corev1.EnvVar{
		Name: name,
		ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: path},
		},
	}
}

// gangPod returns a pod with a device of the namespace in the native PodGroup podGroup, with the volume of dcgm-diag.
func gangPod(namespace, podGroup string) *corev1.Pod {
	pod := devicePod(namespace, 1)
	pod.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: ptr.To(podGroup)}
	pod.Spec.Volumes = []corev1.Volume{{
		Name:         "fabric",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}}

	return pod
}

// gangConfigMapOf reads the gang ConfigMap of the gang gangID in the namespace.
func gangConfigMapOf(ctx context.Context, namespace, gangID string) (*corev1.ConfigMap, error) {
	configMap := &corev1.ConfigMap{}
	err := env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: gang.ConfigMapName(gangID)}, configMap)

	return configMap, err
}

// The preflight webhook of the lifecycle stage, which the kube-apiserver calls for the pods that its entry selects.
var _ = Describe("The preflight webhook of the apiserver", Ordered, func() {
	var (
		prefix     string
		matched    string
		team       string
		other      string
		policyA    string
		policyB    string
		testServer *apiservertesting.TestServer
	)

	BeforeAll(func(ctx SpecContext) {
		prefix = "preflight-" + utilrand.String(5)
		matched = prefix + "-x"
		team = prefix + "-team-a"
		other = "other-" + utilrand.String(5)
		policyA = prefix + "-a"
		policyB = prefix + "-b"

		createNamespaces(ctx, matched, team, other)
		createChartConfiguration(ctx)

		gpus := preflightRule(
			"gpus",
			0,
			incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{podRule(prefix+"-*", "true")}},
			"dcgm-diag",
			"nccl-loopback",
		)
		costly := preflightRule(
			"costly",
			20,
			incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{podRule(prefix+"-*", costlyExpression)}},
			"nccl-loopback",
		)
		labeledExpression := "has(pod.metadata.labels) && 'example.com/loopback' in pod.metadata.labels"
		labeled := preflightRule(
			"labeled",
			10,
			incidentv1alpha1.Match{Any: []incidentv1alpha1.Rule{podRule(prefix+"-team-?", labeledExpression)}},
			"nccl-loopback",
		)
		failedTraining := incidentv1alpha1.LifecycleRule{
			Name:    "failed-training",
			Trigger: incidentv1alpha1.LifecycleTriggerPostflight,
			Match:   incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{podRule(prefix+"-post-*", "true")}},
			Tests:   []incidentv1alpha1.ValidationTestReference{{Name: "collective-test"}},
		}
		createLifecyclePolicy(ctx, policyA, gpus, costly, labeled, failedTraining)

		gangs := preflightRule(
			"gangs",
			10,
			incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{podRule(prefix+"-team-?", "true")}},
			"dcgm-diag",
		)
		gangs.GangDiscovery = &incidentv1alpha1.GangDiscovery{
			Type:    incidentv1alpha1.GangDiscoveryKubernetes,
			Timeout: metav1.Duration{Duration: 10 * time.Minute},
		}
		createLifecyclePolicy(ctx, policyB, gangs)

		tests := testFolder(fmt.Sprintf(diagTestFile, ""), fmt.Sprintf(loopbackTestFile, "loopback"))
		testServer = startPreflightServer(ctx, tests)
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/valid GPU pod returns patch
	It("writes the entry of its template with the namespaces of the Preflight rules and the devices, and keeps the "+
		"labels of the chart",
		func(ctx SpecContext) {
			want := preflightTemplate("").Webhooks[0]
			want.MatchConditions = []admissionregistrationv1.MatchCondition{
				{
					Name:       preflight.NamespacesCondition,
					Expression: fmt.Sprintf(`request.namespace.matches("^(?:%s-.*|%s-team-.)$")`, prefix, prefix),
				},
				{Name: preflight.DevicesCondition, Expression: preflight.DevicesExpression},
			}

			entryWritten := func(g Gomega) {
				configuration, err := chartConfiguration(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(configuration.Labels).To(HaveKeyWithValue(chartLabel, "Helm"))
				g.Expect(configuration.Webhooks).To(ConsistOf(And(
					HaveField("Name", want.Name),
					HaveField("ClientConfig.CABundle", want.ClientConfig.CABundle),
					HaveField("ClientConfig.URL", HaveValue(HaveSuffix(preflight.Path))),
					HaveField("NamespaceSelector", want.NamespaceSelector),
					HaveField("FailurePolicy", want.FailurePolicy),
					HaveField("TimeoutSeconds", want.TimeoutSeconds),
					HaveField("MatchConditions", want.MatchConditions),
				)))
			}

			Eventually(ctx, entryWritten).
				WithTimeout(preflightTimeout).
				Should(Succeed())
		},
	)

	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectInitContainers/existing init containers are appended not replaced
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectInitContainers/imagePullSecrets injected into target pod
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/resources mirrored to init containers
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/common env injected
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/user NCCL env inherited
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/user NCCL env not inherited when disabled
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/user env lower precedence than template
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/user volume mounts inherited
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/DRA claims mirrored when enabled
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestSelectInitContainers/annotation order controls injection order
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectVolumes/nvsentinel socket volume added
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectHealthPublish/label patch with existing labels targets the escaped key
	It("adds the checks of the top Preflight rule that matches a pod with a device, after its init containers, with "+
		"the unix address and the hostPath volume of the socket of the incident relay, and adds the label of the webhook",
		func(ctx SpecContext) {
			train := corev1.Container{
				Name:  "train",
				Image: "train:1.0",
				Env: []corev1.EnvVar{
					{Name: "NCCL_DEBUG", Value: "INFO"},
					{Name: "NCCL_IB_HCA", Value: "mlx5"},
					{Name: "OTHER", Value: "x"},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "host-efa", MountPath: "/opt/efa"},
					{Name: "fabric", MountPath: "/opt/fabric"},
					{Name: "data", MountPath: "/data"},
				},
				Resources: corev1.ResourceRequirements{Claims: []corev1.ResourceClaim{{Name: "nic"}}},
			}
			sidecar := corev1.Container{
				Name:  "sidecar",
				Image: "sidecar:1.0",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{gpuResource: resource.MustParse("8")},
				},
			}

			pod := devicePod(matched, 4, train, sidecar)
			pod.Spec.InitContainers = []corev1.Container{{Name: "setup", Image: "setup:1.0"}}
			pod.Spec.Volumes = []corev1.Volume{
				{Name: "host-efa", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/opt/efa"}}},
				{Name: "fabric", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			}
			pod.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "nic", ResourceClaimName: ptr.To("nic-0")}}
			pod.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "train-pull"}}

			dryRunChecks := func(g Gomega) {
				dryRun := pod.DeepCopy()
				g.Expect(env.Client.Create(ctx, dryRun, client.DryRunAll)).To(Succeed())
				g.Expect(dryRun.Spec.InitContainers).To(HaveLen(3))
			}

			Eventually(ctx, dryRunChecks).
				WithTimeout(preflightTimeout).
				Should(Succeed())

			Expect(createPod(ctx, pod)).To(Succeed())
			Expect(initContainerNames(pod)).To(Equal([]string{"setup", "diag", "loopback"}))

			gpus := corev1.ResourceList{gpuResource: resource.MustParse("8")}
			nodeNameVariable := fieldRefVariable("NODE_NAME", "spec.nodeName")
			addressVariable := corev1.EnvVar{
				Name:  incidentv1alpha1.PreflightAddressVariable,
				Value: "unix://" + apiservertesting.IncidentRelaySocket,
			}

			diag := pod.Spec.InitContainers[1]
			loopback := pod.Spec.InitContainers[2]

			Expect(diag.Env).To(Equal([]corev1.EnvVar{
				{Name: "NCCL_DEBUG", Value: "WARN"},
				nodeNameVariable,
				addressVariable,
				{Name: "NCCL_IB_HCA", Value: "mlx5"},
			}))
			Expect(loopback.Env).To(Equal([]corev1.EnvVar{nodeNameVariable, addressVariable}))

			for _, check := range []corev1.Container{diag, loopback} {
				Expect(apiequality.Semantic.DeepEqual(check.Resources.Limits, gpus)).To(
					BeTrue(),
					"%s: %v",
					check.Name,
					check.Resources.Limits,
				)
				Expect(apiequality.Semantic.DeepEqual(check.Resources.Requests, gpus)).To(
					BeTrue(),
					"%s: %v",
					check.Name,
					check.Resources.Requests,
				)
				Expect(check.Resources.Claims).To(Equal([]corev1.ResourceClaim{{Name: "nic"}}), check.Name)
			}

			Expect(pod.Spec.Volumes).To(HaveLen(5))
			Expect(pod.Spec.Volumes[3]).To(Equal(relayVolume()))
			dshm := pod.Spec.Volumes[4]
			Expect(dshm.Name).To(And(HavePrefix("dshm-"), HaveLen(len("dshm-")+8)))
			Expect(dshm.EmptyDir).To(HaveField("Medium", corev1.StorageMediumMemory))

			relay := corev1.VolumeMount{
				Name:      incidentv1alpha1.PreflightVolumeName,
				MountPath: filepath.Dir(apiservertesting.IncidentRelaySocket),
				ReadOnly:  true,
			}
			Expect(diag.VolumeMounts).To(Equal([]corev1.VolumeMount{
				{Name: dshm.Name, MountPath: "/dev/shm"},
				{Name: "fabric", MountPath: "/opt/fabric"},
				relay,
				{Name: "host-efa", MountPath: "/opt/efa"},
			}))
			Expect(loopback.VolumeMounts).To(Equal([]corev1.VolumeMount{relay}))
			Expect(pod.Spec.ImagePullSecrets).To(Equal([]corev1.LocalObjectReference{
				{Name: "train-pull"},
				{Name: "diag-pull"},
			}))
			Expect(pod.Spec.Containers).To(HaveLen(2))
			Expect(pod.Spec.Containers[0].Env).To(Equal(train.Env))
			Expect(pod.Labels).To(Equal(map[string]string{incidentv1alpha1.PreflightLabel: "true"}))

			labeled := devicePod(team, 1)
			labeled.Labels = map[string]string{"example.com/loopback": "true"}
			Expect(createPod(ctx, labeled)).To(Succeed())
			Expect(initContainerNames(labeled)).To(
				Equal([]string{"loopback"}),
				"the rule labeled of the policy %s wins over the rule gangs of an equal priority",
				policyA,
			)
			Expect(labeled.Labels).To(Equal(map[string]string{
				"example.com/loopback":          "true",
				incidentv1alpha1.PreflightLabel: "true",
			}))
		},
	)

	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectInitContainers/GPU pod with gang enabled and is gang member
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/gang env injected with context
	// NVSentinel: preflight/pkg/gang/discoverer/kubernetes_test.go: TestKubernetesDiscoverer_ExtractGangID
	It("gives a pod of a gang rule the gang variables, the gang volume, the records and the label, and writes no gang "+
		"ConfigMap: the PodGroup of the pod need not exist",
		func(ctx SpecContext) {
			namespace := prefix + "-team-b"
			createNamespaces(ctx, namespace)

			gangID := "kubernetes-" + namespace + "-train"

			dryRunChecks := func(g Gomega) {
				dryRun := gangPod(namespace, "train")
				g.Expect(env.Client.Create(ctx, dryRun, client.DryRunAll)).To(Succeed())
				g.Expect(initContainerNames(dryRun)).To(Equal([]string{"diag"}))
			}

			Eventually(ctx, dryRunChecks).
				WithTimeout(preflightTimeout).
				Should(Succeed())

			pod := gangPod(namespace, "train")
			pod.Annotations = map[string]string{"example.com/owner": "team-b"}
			Expect(createPod(ctx, pod)).To(Succeed())
			Expect(initContainerNames(pod)).To(Equal([]string{"diag"}))

			Expect(pod.Spec.InitContainers[0].Env).To(ContainElements(
				corev1.EnvVar{Name: "GANG_ID", Value: gangID},
				corev1.EnvVar{Name: "GANG_CONFIG_DIR", Value: gang.ConfigMapMountPath},
				corev1.EnvVar{Name: "GANG_TIMEOUT_SECONDS", Value: "600"},
				corev1.EnvVar{Name: "MASTER_PORT", Value: "29500"},
				fieldRefVariable("POD_NAME", "metadata.name"),
				fieldRefVariable("POD_IP", "status.podIP"),
			))
			Expect(pod.Spec.InitContainers[0].VolumeMounts).To(ContainElement(corev1.VolumeMount{
				Name:      healthcache.GangConfigVolumeName,
				MountPath: gang.ConfigMapMountPath,
				ReadOnly:  true,
			}))

			gangVolume := corev1.Volume{
				Name: healthcache.GangConfigVolumeName,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: gang.ConfigMapName(gangID)},
						Optional:             ptr.To(true),
						DefaultMode:          ptr.To(corev1.ConfigMapVolumeSourceDefaultMode),
					},
				},
			}
			Expect(pod.Spec.Volumes).To(ContainElement(gangVolume))
			Expect(pod.Annotations).To(Equal(map[string]string{
				"example.com/owner":                          "team-b",
				incidentv1alpha1.PreflightRuleAnnotation:     policyB + "/gangs",
				incidentv1alpha1.PreflightPodGroupAnnotation: "train",
				incidentv1alpha1.PreflightChecksAnnotation:   "diag",
			}))
			Expect(pod.Labels).To(Equal(map[string]string{incidentv1alpha1.PreflightLabel: "true"}))

			_, err := gangConfigMapOf(ctx, namespace, gangID)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the webhook wrote the gang ConfigMap: %v", err)
		},
	)

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/valid non-GPU pod returns allowed without patch
	It("admits unchanged a pod with no device, and a pod of a namespace of no Preflight rule", func(ctx SpecContext) {
		plain := devicePod(matched, 0)
		Expect(createPod(ctx, plain)).To(Succeed())
		Expect(plain.Spec.InitContainers).To(BeEmpty())

		elsewhere := devicePod(other, 1)
		Expect(createPod(ctx, elsewhere)).To(Succeed())
		Expect(elsewhere.Spec.InitContainers).To(BeEmpty())
	})

	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestValidateConnectorTokenVolume/workload-supplied emptyDir is refused
	It("refuses a pod of a gang rule that names no PodGroup, a pod with a container with the name of a check, and a "+
		"pod with a volume with the name of the volume of the socket of the incident relay",
		func(ctx SpecContext) {
			Expect(createPod(ctx, devicePod(team, 1))).To(MatchError(And(
				ContainSubstring(preflightWebhook),
				ContainSubstring(
					"the Preflight rule %s/gangs has a gang discovery: the pod names no PodGroup in spec.schedulingGroup.podGroupName",
					policyB,
				),
			)))

			withCheckName := devicePod(matched, 1, corev1.Container{Name: "diag", Image: "diag:1.0"})
			Expect(createPod(ctx, withCheckName)).To(MatchError(ContainSubstring(
				"the pod has a container diag, which is the name of a check",
			)))

			reserved := devicePod(matched, 1)
			reserved.Spec.Volumes = []corev1.Volume{{
				Name:         incidentv1alpha1.PreflightVolumeName,
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
			}}
			Expect(createPod(ctx, reserved)).To(MatchError(ContainSubstring(
				"the pod has a volume %s, which is the name of the volume of the socket of the incident relay",
				incidentv1alpha1.PreflightVolumeName,
			)))
		},
	)

	It("refuses a pod whose Preflight rule goes over the cost limit of CEL, with the rule and the cause",
		func(ctx SpecContext) {
			pod := devicePod(matched, 1)
			pod.Labels = map[string]string{costlyLabel: "true"}

			for i := range 500 {
				variable := corev1.EnvVar{Name: fmt.Sprintf("VAR_%d", i), Value: "x"}
				pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, variable)
			}

			refusal := And(
				ContainSubstring(preflightWebhook),
				ContainSubstring(`failed to evaluate rule set "%s/costly"`, policyA),
				ContainSubstring("actual cost limit exceeded"),
			)

			dryRunCreate := func() error {
				return env.Client.Create(ctx, pod.DeepCopy(), client.DryRunAll)
			}

			Eventually(ctx, dryRunCreate).
				WithTimeout(preflightTimeout).
				Should(MatchError(refusal))

			Expect(createPod(ctx, pod)).To(MatchError(refusal))
		},
	)

	It("never gets a pod that its match conditions skip: with the webhook down, only a pod with a device in a "+
		"namespace of the rules fails",
		func(ctx SpecContext) {
			Expect(testServer.Stop()).To(Succeed())

			Expect(createPod(ctx, devicePod(other, 1))).To(Succeed())
			Expect(createPod(ctx, devicePod(matched, 0))).To(Succeed())
			Expect(createPod(ctx, devicePod(matched, 1))).To(MatchError(ContainSubstring(
				"failed calling webhook %q",
				preflightWebhook,
			)))
		},
	)

	It("removes its entry at a start with no Preflight rule", func(ctx SpecContext) {
		for _, name := range []string{policyA, policyB} {
			policy := &incidentv1alpha1.LifecyclePolicy{ObjectMeta: metav1.ObjectMeta{Name: name}}
			Expect(env.Client.Delete(ctx, policy)).To(Succeed())
		}

		startPreflightServer(ctx)

		entryRemoved := func(g Gomega) {
			configuration, err := chartConfiguration(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(configuration.Webhooks).To(BeEmpty())
			g.Expect(configuration.Labels).To(HaveKeyWithValue(chartLabel, "Helm"))
		}

		Eventually(ctx, entryRemoved).
			WithTimeout(preflightTimeout).
			Should(Succeed())
	})
})

// The writes of the entry, which never hold back the readiness of the apiserver.
var _ = Describe("The write of the entry of the preflight webhook", func() {
	It("holds back /readyz until it writes the entry, and tries again until the webhook configuration of the chart exists",
		func(ctx SpecContext) {
			namespace := "preflight-" + utilrand.String(5)
			gpus := preflightRule(
				"gpus",
				0,
				incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{podRule(namespace, "true")}},
				"nccl-loopback",
			)
			createLifecyclePolicy(ctx, namespace, gpus)

			testServer := startPreflightServer(ctx, testFolder(fmt.Sprintf(loopbackTestFile, "loopback")))
			probe := probeConfig(testServer)

			verboseReadyz := func() string {
				_, body := tryGet(ctx, probe, "/readyz?verbose", "")

				return string(body)
			}

			Eventually(ctx, verboseReadyz).
				WithTimeout(preflightTimeout).
				Should(ContainSubstring("[-]" + preflightEntryCheck + " failed"))

			code, body := tryGet(ctx, probe, "/readyz", "")
			Expect(code).To(Equal(http.StatusInternalServerError), string(body))

			_, err := chartConfiguration(ctx)
			Expect(apierrors.IsNotFound(err)).To(
				BeTrue(),
				"the apiserver cannot create the webhook configuration: %v",
				err,
			)

			createChartConfiguration(ctx)

			entryWritten := func(g Gomega) {
				configuration, err := chartConfiguration(ctx)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(configuration.Webhooks).To(ConsistOf(HaveField("Name", preflightWebhook)))
			}

			Eventually(ctx, entryWritten).
				WithTimeout(time.Minute).
				Should(Succeed())
			expectReady(ctx, testServer)
		},
	)
})

// The start of the apiserver, which stops on a Preflight rule that the webhook cannot run.
var _ = Describe("The start of the apiserver with the preflight webhook", func() {
	DescribeTable("fails, with an error that names the rule and the test or the cause",
		func(ctx SpecContext, rule incidentv1alpha1.LifecycleRule, template bool, files []string, messages []string) {
			policy := "start-" + utilrand.String(5)
			createLifecyclePolicy(ctx, policy, rule)

			options := apiservertesting.Options{Full: true}
			if template {
				options.PreflightTemplate = preflightTemplate
			}

			testServer, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				options,
				"--validation-test-dirs="+testFolder(files...),
			)
			if err == nil {
				DeferCleanup(testServer.Stop)
			}

			Expect(err).To(MatchError(ContainSubstring("failed to create the preflight webhook")))

			for _, message := range messages {
				Expect(err).To(MatchError(ContainSubstring(strings.ReplaceAll(message, "<policy>", policy))))
			}
		},
		Entry(
			"a Preflight rule that names a ValidationTest of no file",
			checksRule("true", "dcgm-diag"),
			true,
			nil,
			[]string{"the Preflight rule <policy>/checks names the ValidationTest dcgm-diag: no test file has it"},
		),
		Entry(
			"a Preflight rule that names a test with a Job template",
			checksRule("true", "dcgm-diag"),
			true,
			[]string{jobTestFile},
			[]string{
				"the Preflight rule <policy>/checks names the ValidationTest dcgm-diag",
				"its template is a Job, not a v1 Pod",
			},
		),
		Entry(
			"a Preflight rule that names a test of a plugin",
			checksRule("true", "dcgm-diag"),
			true,
			[]string{pluginTestFile},
			[]string{
				"<policy>/checks names the ValidationTest dcgm-diag",
				"it needs the plugin gpu.example.com",
			},
		),
		Entry(
			"a Pod template with a field that a check does not take",
			checksRule("true", "dcgm-diag"),
			true,
			[]string{fmt.Sprintf(diagTestFile, "tolerations: [{operator: Exists}]")},
			[]string{
				"its Pod template sets spec.tolerations, but a check takes only spec.containers, spec.volumes, " +
					"spec.imagePullSecrets",
			},
		),
		Entry(
			"two checks of a rule with one name",
			checksRule("true", "dcgm-diag", "nccl-loopback"),
			true,
			[]string{fmt.Sprintf(diagTestFile, ""), fmt.Sprintf(loopbackTestFile, "diag")},
			[]string{
				"the Preflight rule <policy>/checks has two checks with the name diag, of the ValidationTests " +
					"dcgm-diag and nccl-loopback",
			},
		),
		Entry(
			"a Pod rule that does not compile",
			checksRule("pod.metadata.name ==", "nccl-loopback"),
			true,
			[]string{fmt.Sprintf(loopbackTestFile, "loopback")},
			[]string{
				"failed to compile the LifecyclePolicies",
				"<policy>/checks",
				"failed to compile match.all[0].expression: invalid rule expression",
			},
		),
		Entry(
			"a Preflight rule and no entry template",
			checksRule("true", "nccl-loopback"),
			false,
			[]string{fmt.Sprintf(loopbackTestFile, "loopback")},
			[]string{"the Preflight rules need --preflight-webhook-template"},
		),
	)
})
