package app_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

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
		TypeMeta: metav1.TypeMeta{APIVersion: admissionregistrationv1.SchemeGroupVersion.String(),
			Kind: "MutatingWebhookConfiguration"},
		ObjectMeta: metav1.ObjectMeta{Name: apiservertesting.PreflightConfiguration},
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name:         preflightWebhook,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: readCA()},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
				Rule: admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"},
					Resources: []string{"pods"}, Scope: ptr.To(admissionregistrationv1.NamespacedScope)},
			}},
			NamespaceSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key: corev1.LabelMetadataName, Operator: metav1.LabelSelectorOpNotIn,
				Values: []string{metav1.NamespaceSystem, metav1.NamespacePublic, corev1.NamespaceNodeLease},
			}}},
			FailurePolicy:           ptr.To(admissionregistrationv1.Fail),
			SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNoneOnDryRun),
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
func podRule(namespace, expression string) v1alpha1.Rule {
	return v1alpha1.Rule{Kind: v1alpha1.RuleKindPod, Namespace: namespace, Expression: expression}
}

// preflightRule returns a Preflight rule with name and priority that runs the tests on the pods of match.
func preflightRule(name string, priority int32, match v1alpha1.Match, tests ...string) v1alpha1.LifecycleRule {
	rule := v1alpha1.LifecycleRule{Name: name, Priority: priority, Trigger: v1alpha1.LifecycleTriggerPreflight,
		Match: match}

	for _, test := range tests {
		rule.Tests = append(rule.Tests, v1alpha1.ValidationTestReference{Name: test})
	}

	return rule
}

// createLifecyclePolicy creates a LifecyclePolicy with name and rules until the container of the spec ends.
func createLifecyclePolicy(ctx context.Context, name string, rules ...v1alpha1.LifecycleRule) {
	GinkgoHelper()

	policy := &v1alpha1.LifecyclePolicy{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.LifecyclePolicySpec{Rules: rules}}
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

	configuration := &admissionregistrationv1.MutatingWebhookConfiguration{ObjectMeta: metav1.ObjectMeta{
		Name: apiservertesting.PreflightConfiguration, Labels: map[string]string{chartLabel: "Helm"}}}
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

	server, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, apiservertesting.Options{
		Full: true, PreflightTemplate: preflightTemplate}, flags...)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)

	return server
}

// devicePod returns a pod of the namespace with the containers, the GPUs in the first container, and an account.
func devicePod(namespace string, gpus int64, containers ...corev1.Container) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{GenerateName: "train-", Namespace: namespace},
		Spec: corev1.PodSpec{ServiceAccountName: podAccount, Containers: containers}}

	if len(pod.Spec.Containers) == 0 {
		pod.Spec.Containers = []corev1.Container{{Name: "train", Image: "train:1.0"}}
	}

	if gpus > 0 {
		pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			gpuResource: *resource.NewQuantity(gpus, resource.DecimalSI)}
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

// createTogether creates the pods at the same time, as the controller of a workload does, and joins the errors.
func createTogether(ctx context.Context, pods ...*corev1.Pod) error {
	errs := make(chan error, len(pods))

	var wg sync.WaitGroup

	for _, pod := range pods {
		wg.Go(func() { errs <- env.Client.Create(ctx, pod) })
	}

	wg.Wait()
	close(errs)

	for _, pod := range pods {
		if pod.Name != "" {
			DeferCleanup(func(ctx context.Context) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)))).To(Succeed())
			})
		}
	}

	var joined []error
	for err := range errs {
		joined = append(joined, err)
	}

	return errors.Join(joined...)
}

// expectReady waits until /readyz of the apiserver answers 200.
func expectReady(ctx context.Context, server *apiservertesting.TestServer) {
	GinkgoHelper()

	probe := &rest.Config{Host: server.URL, Timeout: 10 * time.Second,
		TLSClientConfig: rest.TLSClientConfig{CAData: server.CA}}

	Eventually(ctx, func() int {
		code, _ := tryGet(ctx, probe, "/readyz", "")

		return code
	}).WithTimeout(preflightTimeout).Should(Equal(http.StatusOK))
}

// initContainerNames returns the names of the init containers of the pod.
func initContainerNames(pod *corev1.Pod) []string {
	var names []string
	for _, container := range pod.Spec.InitContainers {
		names = append(names, container.Name)
	}

	return names
}

// reportVolume returns the projected volume of the checks of a pod, with the defaults of the API server.
func reportVolume() corev1.Volume {
	return corev1.Volume{Name: v1alpha1.PreflightVolumeName, VolumeSource: corev1.VolumeSource{
		Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
			{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: options.DefaultTokenAudience,
				ExpirationSeconds: ptr.To[int64](3600), Path: "token"}},
			{ConfigMap: &corev1.ConfigMapProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: v1alpha1.PreflightCAConfigMap},
				Items:                []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}}}},
		}, DefaultMode: ptr.To(corev1.ProjectedVolumeSourceDefaultMode)},
	}}
}

// gangPod returns a pod with a device of the namespace in the native PodGroup podGroup, with the volume of dcgm-diag.
func gangPod(namespace, podGroup string) *corev1.Pod {
	pod := devicePod(namespace, 1)
	pod.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: ptr.To(podGroup)}
	pod.Spec.Volumes = []corev1.Volume{{Name: "fabric",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}

	return pod
}

// gangConfigMapOf reads the gang ConfigMap of the gang gangID in the namespace.
func gangConfigMapOf(ctx context.Context, namespace, gangID string) (*corev1.ConfigMap, error) {
	configMap := &corev1.ConfigMap{}
	err := env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: gang.ConfigMapName(gangID)}, configMap)

	return configMap, err
}

// caCopyOf reads the CA copy of the namespace.
func caCopyOf(ctx context.Context, namespace string) (*corev1.ConfigMap, error) {
	caCopy := &corev1.ConfigMap{}
	err := env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: v1alpha1.PreflightCAConfigMap}, caCopy)

	return caCopy, err
}

// The preflight webhook of the lifecycle stage, which the kube-apiserver calls for the pods that its entry selects.
var _ = Describe("The preflight webhook of the apiserver", Ordered, func() {
	var (
		prefix, matched, team, other string
		policyA, policyB             string
		server                       *apiservertesting.TestServer
	)

	BeforeAll(func(ctx SpecContext) {
		prefix = "preflight-" + utilrand.String(5)
		matched, team, other = prefix+"-x", prefix+"-team-a", "other-"+utilrand.String(5)
		policyA, policyB = prefix+"-a", prefix+"-b"

		createNamespaces(ctx, matched, team, other)
		createChartConfiguration(ctx)

		createLifecyclePolicy(ctx, policyA,
			preflightRule("gpus", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule(prefix+"-*", "true")}},
				"dcgm-diag", "nccl-loopback"),
			preflightRule("labeled", 10, v1alpha1.Match{Any: []v1alpha1.Rule{podRule(prefix+"-team-?",
				"has(pod.metadata.labels) && 'example.com/loopback' in pod.metadata.labels")}}, "nccl-loopback"),
			v1alpha1.LifecycleRule{Name: "failed-training", Trigger: v1alpha1.LifecycleTriggerPostflight,
				Match: v1alpha1.Match{All: []v1alpha1.Rule{podRule(prefix+"-post-*", "true")}},
				Tests: []v1alpha1.ValidationTestReference{{Name: "collective-test"}}})

		gangs := preflightRule("gangs", 10, v1alpha1.Match{All: []v1alpha1.Rule{podRule(prefix+"-team-?", "true")}},
			"dcgm-diag")
		gangs.GangDiscovery = &v1alpha1.GangDiscovery{Type: v1alpha1.GangDiscoveryKubernetes,
			Timeout: metav1.Duration{Duration: 10 * time.Minute}}
		createLifecyclePolicy(ctx, policyB, gangs)

		server = startPreflightServer(ctx, testFolder(fmt.Sprintf(diagTestFile, ""),
			fmt.Sprintf(loopbackTestFile, "loopback")))
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/valid GPU pod returns patch
	It("writes the entry of its template with the namespaces of the Preflight rules and the devices, and keeps the "+
		"labels of the chart", func(ctx SpecContext) {
		want := preflightTemplate("").Webhooks[0]
		want.MatchConditions = []admissionregistrationv1.MatchCondition{
			{Name: preflight.NamespacesCondition,
				Expression: fmt.Sprintf(`request.namespace.matches("^(?:%s-.*|%s-team-.)$")`, prefix, prefix)},
			{Name: preflight.DevicesCondition, Expression: preflight.DevicesExpression},
		}

		Eventually(ctx, func(g Gomega) {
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
		}).WithTimeout(preflightTimeout).Should(Succeed())
	})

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
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectConnectorToken/volume, mount and env injected when audience configured
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectHealthPublish/env, CA mount, CA volume and label with a CA
	It("adds the checks of the top Preflight rule that matches a pod with a device, after its init containers, with "+
		"the address of the incident gRPC API and the volume of a pod token and the CA copy",
		func(ctx SpecContext) {
			train := corev1.Container{Name: "train", Image: "train:1.0",
				Env: []corev1.EnvVar{{Name: "NCCL_DEBUG", Value: "INFO"}, {Name: "NCCL_IB_HCA", Value: "mlx5"},
					{Name: "OTHER", Value: "x"}},
				VolumeMounts: []corev1.VolumeMount{{Name: "host-efa", MountPath: "/opt/efa"},
					{Name: "fabric", MountPath: "/opt/fabric"}, {Name: "data", MountPath: "/data"}},
				Resources: corev1.ResourceRequirements{Claims: []corev1.ResourceClaim{{Name: "nic"}}}}
			sidecar := corev1.Container{Name: "sidecar", Image: "sidecar:1.0", Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{gpuResource: resource.MustParse("8")}}}

			pod := devicePod(matched, 4, train, sidecar)
			pod.Spec.InitContainers = []corev1.Container{{Name: "setup", Image: "setup:1.0"}}
			pod.Spec.Volumes = []corev1.Volume{
				{Name: "host-efa", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
					Path: "/opt/efa"}}},
				{Name: "fabric", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			}
			pod.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "nic", ResourceClaimName: ptr.To("nic-0")}}
			pod.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "train-pull"}}

			Eventually(ctx, func(g Gomega) {
				dryRun := pod.DeepCopy()
				g.Expect(env.Client.Create(ctx, dryRun, client.DryRunAll)).To(Succeed())
				g.Expect(dryRun.Spec.InitContainers).To(HaveLen(3))
			}).WithTimeout(preflightTimeout).Should(Succeed())

			Expect(createPod(ctx, pod)).To(Succeed())
			Expect(initContainerNames(pod)).To(Equal([]string{"setup", "diag", "loopback"}))

			gpus := corev1.ResourceList{gpuResource: resource.MustParse("8")}
			nodeName := corev1.EnvVar{Name: "NODE_NAME", ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "spec.nodeName"}}}
			address := corev1.EnvVar{Name: v1alpha1.PreflightAddressVariable,
				Value: apiservertesting.IncidentServiceAddress}

			diag, loopback := pod.Spec.InitContainers[1], pod.Spec.InitContainers[2]
			Expect(diag.Env).To(Equal([]corev1.EnvVar{{Name: "NCCL_DEBUG", Value: "WARN"}, nodeName, address,
				{Name: "NCCL_IB_HCA", Value: "mlx5"}}))
			Expect(loopback.Env).To(Equal([]corev1.EnvVar{nodeName, address}))

			for _, check := range []corev1.Container{diag, loopback} {
				Expect(apiequality.Semantic.DeepEqual(check.Resources.Limits, gpus)).To(BeTrue(), "%s: %v",
					check.Name, check.Resources.Limits)
				Expect(apiequality.Semantic.DeepEqual(check.Resources.Requests, gpus)).To(BeTrue(), "%s: %v",
					check.Name, check.Resources.Requests)
				Expect(check.Resources.Claims).To(Equal([]corev1.ResourceClaim{{Name: "nic"}}), check.Name)
			}

			Expect(pod.Spec.Volumes).To(HaveLen(5))
			Expect(pod.Spec.Volumes[3]).To(Equal(reportVolume()))
			dshm := pod.Spec.Volumes[4]
			Expect(dshm.Name).To(And(HavePrefix("dshm-"), HaveLen(len("dshm-")+8)))
			Expect(dshm.EmptyDir).To(HaveField("Medium", corev1.StorageMediumMemory))

			report := corev1.VolumeMount{Name: v1alpha1.PreflightVolumeName, MountPath: v1alpha1.PreflightVolumePath,
				ReadOnly: true}
			Expect(diag.VolumeMounts).To(Equal([]corev1.VolumeMount{{Name: dshm.Name, MountPath: "/dev/shm"},
				{Name: "fabric", MountPath: "/opt/fabric"}, report, {Name: "host-efa", MountPath: "/opt/efa"}}))
			Expect(loopback.VolumeMounts).To(Equal([]corev1.VolumeMount{report}))
			Expect(pod.Spec.ImagePullSecrets).To(Equal([]corev1.LocalObjectReference{{Name: "train-pull"},
				{Name: "diag-pull"}}))
			Expect(pod.Spec.Containers).To(HaveLen(2))
			Expect(pod.Spec.Containers[0].Env).To(Equal(train.Env))

			labeled := devicePod(team, 1)
			labeled.Labels = map[string]string{"example.com/loopback": "true"}
			Expect(createPod(ctx, labeled)).To(Succeed())
			Expect(initContainerNames(labeled)).To(Equal([]string{"loopback"}),
				"the rule labeled of the policy %s wins over the rule gangs of an equal priority", policyA)
		})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/EnsureCA callback invoked with the pod namespace after injection
	// NVSentinel: preflight/pkg/controller/ca_configmap_test.go: TestCABundleSync_Ensure/creates the copy with the bundle and labels
	// NVSentinel: preflight/pkg/controller/ca_configmap_test.go: TestCABundleSync_Ensure/updates the copy when the file changed
	It("writes the CA copy for the first pod with checks of a namespace, but not for a dry run, and writes the CA "+
		"over a copy of another CA", func(ctx SpecContext) {
		namespace := prefix + "-ca"
		createNamespaces(ctx, namespace)

		fabricPod := func() *corev1.Pod {
			pod := devicePod(namespace, 1)
			pod.Spec.Volumes = []corev1.Volume{{Name: "fabric",
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}

			return pod
		}

		Eventually(ctx, func(g Gomega) {
			dryRun := fabricPod()
			g.Expect(env.Client.Create(ctx, dryRun, client.DryRunAll)).To(Succeed())
			g.Expect(initContainerNames(dryRun)).To(Equal([]string{"diag", "loopback"}))
		}).WithTimeout(preflightTimeout).Should(Succeed())

		_, err := caCopyOf(ctx, namespace)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a dry run wrote the CA copy: %v", err)

		Expect(createPod(ctx, fabricPod())).To(Succeed())

		hash := sha256.Sum256(readCA())
		caCopy, err := caCopyOf(ctx, namespace)
		Expect(err).NotTo(HaveOccurred())
		Expect(caCopy.Data).To(Equal(map[string]string{"ca.crt": string(readCA())}))
		Expect(caCopy.Labels).To(HaveKeyWithValue(v1alpha1.PreflightLabel, "true"))
		Expect(caCopy.Annotations).To(HaveKeyWithValue(v1alpha1.PreflightCAHashAnnotation,
			hex.EncodeToString(hash[:])))
		Expect(caCopy.OwnerReferences).To(BeEmpty())

		caCopy.Data["ca.crt"] = "the bundle of another CA"
		caCopy.Annotations[v1alpha1.PreflightCAHashAnnotation] = "another-ca"
		Expect(env.Client.Update(ctx, caCopy)).To(Succeed())

		Eventually(ctx, func(g Gomega) {
			g.Expect(createPod(ctx, fabricPod())).To(Succeed())

			written, err := caCopyOf(ctx, namespace)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(written.Data).To(Equal(map[string]string{"ca.crt": string(readCA())}))
			g.Expect(written.Annotations).To(HaveKeyWithValue(v1alpha1.PreflightCAHashAnnotation,
				hex.EncodeToString(hash[:])))
		}).WithTimeout(preflightTimeout).Should(Succeed())
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/gang registration callback invoked
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestInjectInitContainers/GPU pod with gang enabled and is gang member
	// NVSentinel: preflight/pkg/webhook/injector_test.go: TestBuildInitContainers/gang env injected with context
	// NVSentinel: preflight/pkg/controller/gang_controller_test.go: TestGangController_WebhookRegistration/creates skeleton ConfigMap with owner reference
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator_test.go: TestEnsureConfigMap/creates ConfigMap when missing
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator_test.go: TestEnsureConfigMap/noop when ConfigMap already exists
	// NVSentinel: preflight/pkg/gang/discoverer/kubernetes_test.go: TestKubernetesDiscoverer_ExtractGangID
	It("gives each pod of a gang rule the gang variables, the gang volume and the records, and admits the first pods "+
		"of a gang, which arrive together: their writes create the gang ConfigMap with the native PodGroup as owner, "+
		"and the CA copy, but not for a dry run", func(ctx SpecContext) {
		namespace := prefix + "-team-b"
		createNamespaces(ctx, namespace)

		podGroup := &schedulingv1beta1.PodGroup{ObjectMeta: metav1.ObjectMeta{Name: "train", Namespace: namespace},
			Spec: schedulingv1beta1.PodGroupSpec{SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: 3}}}}
		Expect(env.Client.Create(ctx, podGroup)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, podGroup))).To(Succeed())
		})

		gangID := "kubernetes-" + namespace + "-train"

		Eventually(ctx, func(g Gomega) {
			dryRun := gangPod(namespace, podGroup.Name)
			g.Expect(env.Client.Create(ctx, dryRun, client.DryRunAll)).To(Succeed())
			g.Expect(initContainerNames(dryRun)).To(Equal([]string{"diag"}))
		}).WithTimeout(preflightTimeout).Should(Succeed())

		_, err := gangConfigMapOf(ctx, namespace, gangID)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a dry run wrote the gang ConfigMap: %v", err)

		pods := []*corev1.Pod{gangPod(namespace, podGroup.Name), gangPod(namespace, podGroup.Name),
			gangPod(namespace, podGroup.Name)}
		Expect(createTogether(ctx, pods...)).To(Succeed(), "a create that finds a ConfigMap with the label of the "+
			"webhook admits its pod")

		pod := pods[0]
		Expect(initContainerNames(pod)).To(Equal([]string{"diag"}))

		fieldRef := func(name, path string) corev1.EnvVar {
			return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: path}}}
		}

		Expect(pod.Spec.InitContainers[0].Env).To(ContainElements(
			corev1.EnvVar{Name: "GANG_ID", Value: gangID},
			corev1.EnvVar{Name: "GANG_CONFIG_DIR", Value: gang.ConfigMapMountPath},
			corev1.EnvVar{Name: "GANG_TIMEOUT_SECONDS", Value: "600"},
			corev1.EnvVar{Name: "MASTER_PORT", Value: "29500"},
			fieldRef("POD_NAME", "metadata.name"),
			fieldRef("POD_IP", "status.podIP")))
		Expect(pod.Spec.InitContainers[0].VolumeMounts).To(ContainElement(corev1.VolumeMount{
			Name: cache.GangConfigVolumeName, MountPath: gang.ConfigMapMountPath, ReadOnly: true}))
		Expect(pod.Spec.Volumes).To(ContainElement(corev1.Volume{Name: cache.GangConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: gang.ConfigMapName(gangID)},
				Optional:             ptr.To(true), DefaultMode: ptr.To(corev1.ConfigMapVolumeSourceDefaultMode)}}}))
		Expect(pod.Annotations).To(Equal(map[string]string{
			v1alpha1.PreflightRuleAnnotation:     policyB + "/gangs",
			v1alpha1.PreflightPodGroupAnnotation: podGroup.Name,
			v1alpha1.PreflightChecksAnnotation:   "diag",
		}))

		configMap, err := gangConfigMapOf(ctx, namespace, gangID)
		Expect(err).NotTo(HaveOccurred())
		Expect(configMap.Labels).To(HaveKeyWithValue(v1alpha1.PreflightLabel, "true"))
		Expect(configMap.Data).To(Equal(map[string]string{gang.DataKeyExpectedCount: "0", gang.DataKeyMasterPort: "29500",
			gang.DataKeyPeers: "", gang.DataKeyMasterAddr: "", gang.DataKeyGangID: gangID}))
		Expect(configMap.OwnerReferences).To(ConsistOf(metav1.OwnerReference{
			APIVersion: schedulingv1beta1.SchemeGroupVersion.String(), Kind: "PodGroup", Name: podGroup.Name,
			UID: podGroup.UID}))

		By("a pod with annotations of its own, whose PodGroup does not exist yet")

		later := gangPod(namespace, "later")
		later.Annotations = map[string]string{"example.com/owner": "team-b"}
		Expect(createPod(ctx, later)).To(Succeed())
		Expect(later.Annotations).To(HaveKeyWithValue("example.com/owner", "team-b"))
		Expect(later.Annotations).To(HaveKeyWithValue(v1alpha1.PreflightPodGroupAnnotation, "later"))

		configMap, err = gangConfigMapOf(ctx, namespace, "kubernetes-"+namespace+"-later")
		Expect(err).NotTo(HaveOccurred())
		Expect(configMap.OwnerReferences).To(BeEmpty(), "the preflight controller sets the owner later")
	})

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
	It("refuses a pod of a gang rule that names no PodGroup, a pod with a container with the name of a check, a pod "+
		"with a volume with the name of the volume of the checks, and a pod whose CA copy or gang ConfigMap has the "+
		"name of a ConfigMap that the apiserver did not write, and never writes over it", func(ctx SpecContext) {
		Expect(createPod(ctx, devicePod(team, 1))).To(MatchError(And(ContainSubstring(preflightWebhook),
			ContainSubstring("the Preflight rule %s/gangs has a gang discovery: the pod names no PodGroup in "+
				"spec.schedulingGroup.podGroupName", policyB))))

		Expect(createPod(ctx, devicePod(matched, 1, corev1.Container{Name: "diag", Image: "diag:1.0"}))).To(
			MatchError(ContainSubstring("the pod has a container diag, which is the name of a check")))

		reserved := devicePod(matched, 1)
		reserved.Spec.Volumes = []corev1.Volume{{Name: v1alpha1.PreflightVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
		Expect(createPod(ctx, reserved)).To(MatchError(ContainSubstring("the pod has a volume %s, which is the name "+
			"of the volume of the token and the CA bundle of the checks", v1alpha1.PreflightVolumeName)))

		foreign := prefix + "-foreign"
		createNamespaces(ctx, foreign)

		configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: v1alpha1.PreflightCAConfigMap,
			Namespace: foreign}, Data: map[string]string{"ca.crt": "the CA of a user"}}
		Expect(env.Client.Create(ctx, configMap)).To(Succeed())

		Expect(createPod(ctx, devicePod(foreign, 1))).To(MatchError(ContainSubstring("the ConfigMap %s of the "+
			"namespace %s exists, and the apiserver did not write it", v1alpha1.PreflightCAConfigMap, foreign)))
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())
		Expect(configMap.Data).To(Equal(map[string]string{"ca.crt": "the CA of a user"}))

		userGang := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Name: gang.ConfigMapName("kubernetes-" + team + "-foreign"), Namespace: team},
			Data: map[string]string{gang.DataKeyPeers: "the data of a user"}}
		Expect(env.Client.Create(ctx, userGang)).To(Succeed())

		Expect(createPod(ctx, gangPod(team, "foreign"))).To(MatchError(ContainSubstring("the ConfigMap %s of the "+
			"namespace %s exists, and the apiserver did not write it", userGang.Name, team)))
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(userGang), userGang)).To(Succeed())
		Expect(userGang.Data).To(Equal(map[string]string{gang.DataKeyPeers: "the data of a user"}))
		Expect(userGang.Labels).To(BeEmpty())
		Expect(userGang.OwnerReferences).To(BeEmpty())
	})

	It("never gets a pod that its match conditions skip: with the webhook down, only a pod with a device in a "+
		"namespace of the rules fails", func(ctx SpecContext) {
		Expect(server.Stop()).To(Succeed())

		Expect(createPod(ctx, devicePod(other, 1))).To(Succeed())
		Expect(createPod(ctx, devicePod(matched, 0))).To(Succeed())
		Expect(createPod(ctx, devicePod(matched, 1))).To(MatchError(ContainSubstring(
			"failed calling webhook %q", preflightWebhook)))
	})

	It("removes its entry at a start with no Preflight rule", func(ctx SpecContext) {
		for _, name := range []string{policyA, policyB} {
			Expect(env.Client.Delete(ctx, &v1alpha1.LifecyclePolicy{ObjectMeta: metav1.ObjectMeta{Name: name}})).
				To(Succeed())
		}

		startPreflightServer(ctx)

		Eventually(ctx, func(g Gomega) {
			configuration, err := chartConfiguration(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(configuration.Webhooks).To(BeEmpty())
			g.Expect(configuration.Labels).To(HaveKeyWithValue(chartLabel, "Helm"))
		}).WithTimeout(preflightTimeout).Should(Succeed())
	})
})

// The writes of the entry, which never hold back the readiness of the apiserver.
var _ = Describe("The write of the entry of the preflight webhook", func() {
	It("does not hold back /readyz, tries again, and writes the entry once the webhook configuration of the "+
		"chart exists", func(ctx SpecContext) {
		namespace := "preflight-" + utilrand.String(5)
		createLifecyclePolicy(ctx, namespace, preflightRule("gpus", 0,
			v1alpha1.Match{All: []v1alpha1.Rule{podRule(namespace, "true")}}, "nccl-loopback"))

		expectReady(ctx, startPreflightServer(ctx, testFolder(fmt.Sprintf(loopbackTestFile, "loopback"))))

		_, err := chartConfiguration(ctx)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the apiserver cannot create the webhook configuration: %v",
			err)

		createChartConfiguration(ctx)

		Eventually(ctx, func(g Gomega) {
			configuration, err := chartConfiguration(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(configuration.Webhooks).To(ConsistOf(HaveField("Name", preflightWebhook)))
		}).WithTimeout(time.Minute).Should(Succeed())
	})
})

// An apiserver whose account has no right on the ConfigMaps: its readiness never waits for the cache of the CA copies.
var _ = Describe("An apiserver with no right on the ConfigMaps", func() {
	It("is ready with no Preflight rule, and with a Preflight rule refuses only a pod with checks, with the cause, "+
		"while its cache cannot list the CA copies", func(ctx SpecContext) {
		kubeconfig, err := apiservertesting.AddServerUserWithoutConfigMaps(ctx, env, GinkgoT().TempDir(),
			"apiserver-no-configmaps")
		Expect(err).NotTo(HaveOccurred())

		By("with no Preflight rule")
		plain, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir, apiservertesting.Options{Full: true})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(plain.Stop)
		expectReady(ctx, plain)

		By("with a Preflight rule")
		namespace := "preflight-" + utilrand.String(5)
		createNamespaces(ctx, namespace)
		createChartConfiguration(ctx)
		createLifecyclePolicy(ctx, namespace, preflightRule("labeled", 0, v1alpha1.Match{All: []v1alpha1.Rule{
			podRule(namespace, "has(pod.metadata.labels) && 'example.com/checks' in pod.metadata.labels")}},
			"nccl-loopback"))

		preflighted, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir, apiservertesting.Options{
			Full: true, PreflightTemplate: preflightTemplate},
			"--validation-test-dirs="+testFolder(fmt.Sprintf(loopbackTestFile, "loopback")))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(preflighted.Stop)
		expectReady(ctx, preflighted)

		checked := devicePod(namespace, 1)
		checked.Labels = map[string]string{"example.com/checks": "true"}

		Eventually(ctx, func(g Gomega) {
			dryRun := checked.DeepCopy()
			g.Expect(env.Client.Create(ctx, dryRun, client.DryRunAll)).To(Succeed())
			g.Expect(initContainerNames(dryRun)).To(Equal([]string{"loopback"}))
		}).WithTimeout(preflightTimeout).Should(Succeed())

		Expect(createPod(ctx, checked)).To(MatchError(ContainSubstring(
			"the cache of the apiserver has not listed the ConfigMaps of the webhook yet")))

		unchecked := devicePod(namespace, 1)
		Expect(createPod(ctx, unchecked)).To(Succeed())
		Expect(unchecked.Spec.InitContainers).To(BeEmpty())
	})
})

// The start of the apiserver, which stops on a Preflight rule that the webhook cannot run.
var _ = Describe("The start of the apiserver with the preflight webhook", func() {
	DescribeTable("fails, with an error that names the rule and the test or the cause",
		func(ctx SpecContext, rule v1alpha1.LifecycleRule, template bool, files []string, messages []string) {
			policy := "start-" + utilrand.String(5)
			createLifecyclePolicy(ctx, policy, rule)

			options := apiservertesting.Options{Full: true}
			if template {
				options.PreflightTemplate = preflightTemplate
			}

			server, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, options,
				"--validation-test-dirs="+testFolder(files...))
			if err == nil {
				DeferCleanup(server.Stop)
			}

			Expect(err).To(MatchError(ContainSubstring("failed to create the preflight webhook")))

			for _, message := range messages {
				Expect(err).To(MatchError(ContainSubstring(strings.ReplaceAll(message, "<policy>", policy))))
			}
		},
		Entry("a Preflight rule that names a ValidationTest of no file",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "true")}}, "dcgm-diag"),
			true, nil,
			[]string{"the Preflight rule <policy>/checks names the ValidationTest dcgm-diag: no test file has it"}),
		Entry("a Preflight rule that names a test with a Job template",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "true")}}, "dcgm-diag"),
			true, []string{jobTestFile},
			[]string{"the Preflight rule <policy>/checks names the ValidationTest dcgm-diag",
				"its template is a Job, not a v1 Pod"}),
		Entry("a Preflight rule that names a test of a plugin",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "true")}}, "dcgm-diag"),
			true, []string{pluginTestFile},
			[]string{"<policy>/checks names the ValidationTest dcgm-diag", "it needs the plugin gpu.example.com"}),
		Entry("a Pod template with a field that a check does not take",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "true")}}, "dcgm-diag"),
			true, []string{fmt.Sprintf(diagTestFile, "tolerations: [{operator: Exists}]")},
			[]string{"its Pod template sets spec.tolerations, but a check takes only spec.containers, spec.volumes, " +
				"spec.imagePullSecrets"}),
		Entry("two checks of a rule with one name",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "true")}}, "dcgm-diag",
				"nccl-loopback"),
			true, []string{fmt.Sprintf(diagTestFile, ""), fmt.Sprintf(loopbackTestFile, "diag")},
			[]string{"the Preflight rule <policy>/checks has two checks with the name diag, of the ValidationTests " +
				"dcgm-diag and nccl-loopback"}),
		Entry("a Pod rule that does not compile",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "pod.metadata.name ==")}},
				"nccl-loopback"),
			true, []string{fmt.Sprintf(loopbackTestFile, "loopback")},
			[]string{"failed to compile the LifecyclePolicies", "<policy>/checks",
				"failed to compile match.all[0].expression: invalid rule expression"}),
		Entry("a glob pattern of a ValidationTest that does not parse",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "true")}}, "nccl-loopback"),
			true, []string{badGlobTestFile},
			[]string{"failed to load the ValidationTests", "spec.envPatterns", "NCCL_["}),
		Entry("a Preflight rule and no entry template",
			preflightRule("checks", 0, v1alpha1.Match{All: []v1alpha1.Rule{podRule("", "true")}}, "nccl-loopback"),
			false, []string{fmt.Sprintf(loopbackTestFile, "loopback")},
			[]string{"the Preflight rules need --preflight-webhook-template"}),
	)
})
