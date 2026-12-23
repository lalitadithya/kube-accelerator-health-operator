package gang

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// The names of the specs.
const (
	// gangRule is the name of the Preflight rule of the specs, in the LifecyclePolicy of the suite.
	gangRule = "gangs"
	// gangCheck is the check of the pods of the specs.
	gangCheck = "nccl-allreduce"
	// gangTimeout is the longest wait of a spec for the preflight controller.
	gangTimeout = 30 * time.Second
)

// startController runs the preflight controller for the rule of native gangs of a new policy, and returns the rule.
func startController(ctx context.Context) string {
	GinkgoHelper()

	policy := &v1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "gangs-" + utilrand.String(6)},
		Spec: v1alpha1.LifecyclePolicySpec{Rules: []v1alpha1.LifecycleRule{{
			Name:    gangRule,
			Trigger: v1alpha1.LifecycleTriggerPreflight,
			Match:   v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindPod, Expression: "true"}}},
			Tests:   []v1alpha1.ValidationTestReference{{Name: gangCheck}},
			GangDiscovery: &v1alpha1.GangDiscovery{Type: v1alpha1.GangDiscoveryKubernetes,
				Timeout: metav1.Duration{Duration: 10 * time.Minute}},
		}}},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, policy)).To(Succeed()) })

	policies, err := lifecyclepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	discoverers, err := NewDiscoverers(policies)
	Expect(err).NotTo(HaveOccurred())

	options := env.ManagerOptions()
	options.Cache = healthcache.OptionsFor(nodecache.NewPruningKeys(), nil, nil)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())
	Expect(NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetRESTMapper(), discoverers).
		SetupWithManager(mgr)).To(Succeed())

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).WithTimeout(gangTimeout).Should(BeClosed())
	})

	return policy.Name + "/" + gangRule
}

// createNamespace creates a namespace for the gang of a spec, and deletes it after the spec.
func createNamespace(ctx context.Context) string {
	GinkgoHelper()

	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "gang-" + utilrand.String(6)}}
	Expect(env.Client.Create(ctx, namespace)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, namespace))).To(Succeed())
	})

	return namespace.Name
}

// createPodGroup creates the native PodGroup name of the namespace, a gang of minCount pods.
func createPodGroup(ctx context.Context, namespace, name string, minCount int32) *schedulingv1beta1.PodGroup {
	GinkgoHelper()

	podGroup := &schedulingv1beta1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: schedulingv1beta1.PodGroupSpec{SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
			Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: minCount}}},
	}
	Expect(env.Client.Create(ctx, podGroup)).To(Succeed())

	return podGroup
}

// createGangPod creates the pod name of the PodGroup with the label, the records and the gang volume of configMap.
func createGangPod(ctx context.Context, configMap *corev1.ConfigMap, rule, podGroup, name string) *corev1.Pod {
	GinkgoHelper()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: configMap.Namespace,
			Labels: map[string]string{v1alpha1.PreflightLabel: "true"}, Annotations: map[string]string{
				v1alpha1.PreflightRuleAnnotation:     rule,
				v1alpha1.PreflightPodGroupAnnotation: podGroup,
				v1alpha1.PreflightChecksAnnotation:   gangCheck,
			}},
		Spec: corev1.PodSpec{
			NodeName:        "node-" + name,
			SchedulingGroup: &corev1.PodSchedulingGroup{PodGroupName: ptr.To(podGroup)},
			Containers:      []corev1.Container{{Name: "train", Image: "train:1.0"}},
			Volumes: []corev1.Volume{{Name: healthcache.GangConfigVolumeName, VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: configMap.Name},
					Optional:             ptr.To(true)}}}},
		},
	}
	Expect(env.Client.Create(ctx, pod)).To(Succeed())

	return pod
}

// setIP gives the pod the phase and the IP, as the kubelet does when the sandbox of the pod starts.
func setIP(ctx context.Context, pod *corev1.Pod, phase corev1.PodPhase, ip string) {
	GinkgoHelper()

	pod.Status.Phase = phase
	pod.Status.PodIP = ip
	pod.Status.PodIPs = []corev1.PodIP{{IP: ip}}
	Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
}

// gangConfigMap reads the gang ConfigMap.
func gangConfigMap(ctx context.Context, configMap *corev1.ConfigMap) (*corev1.ConfigMap, error) {
	read := &corev1.ConfigMap{}
	err := env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), read)

	return read, err
}

// ownedBy matches the reference to the native PodGroup.
func ownedBy(podGroup *schedulingv1beta1.PodGroup) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: schedulingv1beta1.SchemeGroupVersion.String(), Kind: "PodGroup",
		Name: podGroup.Name, UID: podGroup.UID}
}

// The preflight controller, which creates the gang ConfigMaps of the pods with the label of the webhook.
var _ = Describe("The preflight controller", func() {
	// NVSentinel: preflight/pkg/controller/gang_controller_test.go: TestGangController_WebhookRegistration/creates skeleton ConfigMap with owner reference
	// NVSentinel: preflight/pkg/controller/gang_controller_test.go: TestGangController_WebhookRegistration/RegisterPod then reconcile fills peers
	// NVSentinel: preflight/pkg/controller/gang_controller_test.go: TestGangController_Reconcile/pod with IP belonging to gang registers peer
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator_test.go: TestEnsureConfigMap/creates ConfigMap with owner reference
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator_test.go: TestRegisterPeer/registers first peer and sets master
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator_test.go: TestRegisterPeer/registers second peer sorted alphabetically
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator_test.go: TestRegisterPeer/peer with empty IP is skipped
	// NVSentinel: preflight/pkg/gang/discoverer/kubernetes_test.go: TestKubernetesDiscoverer_DiscoverPeers
	It("creates the gang ConfigMap of the pods with the label of the webhook, with the size of the native PodGroup "+
		"and the PodGroup as owner, and adds the peers of the pods as they get IPs, in the order of their names, "+
		"with their ranks, their checks and the IP of rank 0", func(ctx SpecContext) {
		rule := startController(ctx)
		namespace := createNamespace(ctx)
		podGroup := createPodGroup(ctx, namespace, "train", 2)
		gangID := "kubernetes-" + namespace + "-train"
		configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: ConfigMapName(gangID)}}

		second := createGangPod(ctx, configMap, rule, podGroup.Name, "worker-1")
		first := createGangPod(ctx, configMap, rule, podGroup.Name, "worker-0")

		Eventually(ctx, func(g Gomega) {
			written, err := gangConfigMap(ctx, configMap)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(written.Data).To(Equal(map[string]string{
				DataKeyExpectedCount: "2",
				DataKeyMasterPort:    "29500",
				DataKeyPeers:         "",
				DataKeyMasterAddr:    "",
				DataKeyGangID:        gangID,
			}))
			g.Expect(written.Labels).To(Equal(map[string]string{v1alpha1.PreflightLabel: "true"}))
			g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
		}).WithTimeout(gangTimeout).Should(Succeed(), "the pods have no IP")

		setIP(ctx, second, corev1.PodRunning, "10.0.0.2")

		Eventually(ctx, func(g Gomega) {
			written, err := gangConfigMap(ctx, configMap)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(written.Data).To(HaveKeyWithValue(DataKeyPeers, "worker-1;10.0.0.2;0;"+gangCheck))
			g.Expect(written.Data).To(HaveKeyWithValue(DataKeyMasterAddr, "10.0.0.2"))
		}).WithTimeout(gangTimeout).Should(Succeed(), "one pod has an IP")

		setIP(ctx, first, corev1.PodPending, "10.0.0.1")

		Eventually(ctx, func(g Gomega) {
			written, err := gangConfigMap(ctx, configMap)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(written.Data).To(Equal(map[string]string{
				DataKeyExpectedCount: "2",
				DataKeyMasterPort:    "29500",
				DataKeyPeers:         "worker-0;10.0.0.1;0;" + gangCheck + "\nworker-1;10.0.0.2;1;" + gangCheck,
				DataKeyMasterAddr:    "10.0.0.1",
				DataKeyGangID:        gangID,
			}))
			g.Expect(written.Labels).To(Equal(map[string]string{v1alpha1.PreflightLabel: "true"}))
			g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
		}).WithTimeout(gangTimeout).Should(Succeed(), "both pods have an IP")
	})

	It("creates no gang ConfigMap while the PodGroup of the gang is absent, and creates it with the PodGroup as "+
		"owner once the PodGroup exists", func(ctx SpecContext) {
		rule := startController(ctx)
		namespace := createNamespace(ctx)
		configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace,
			Name: ConfigMapName("kubernetes-" + namespace + "-train")}}

		setIP(ctx, createGangPod(ctx, configMap, rule, "train", "worker-0"), corev1.PodRunning, "10.0.0.1")

		Consistently(ctx, func() error {
			_, err := gangConfigMap(ctx, configMap)

			return err
		}).WithTimeout(2*time.Second).Should(Satisfy(apierrors.IsNotFound), "the size of a gang comes only from its "+
			"PodGroup")

		podGroup := createPodGroup(ctx, namespace, "train", 1)

		Eventually(ctx, func(g Gomega) {
			written, err := gangConfigMap(ctx, configMap)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(written.Data).To(HaveKeyWithValue(DataKeyExpectedCount, "1"))
			g.Expect(written.Data).To(HaveKeyWithValue(DataKeyPeers, "worker-0;10.0.0.1;0;"+gangCheck))
			g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
		}).WithTimeout(gangTimeout).Should(Succeed())
	})

	It("never writes a ConfigMap that the gang volume of a pod names, when it is not the gang ConfigMap of the "+
		"PodGroup of the pod: it neither changes nor creates it", func(ctx SpecContext) {
		rule := startController(ctx)
		namespace := createNamespace(ctx)
		createPodGroup(ctx, namespace, "train", 1)

		target := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "app-config", Namespace: namespace},
			Data: map[string]string{DataKeyPeers: "owned-by-operator", "settings": "keep"}}
		Expect(env.Client.Create(ctx, target)).To(Succeed())

		absent := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "app-config-next", Namespace: namespace}}

		setIP(ctx, createGangPod(ctx, target, rule, "train", "forged-0"), corev1.PodRunning, "10.9.9.9")
		setIP(ctx, createGangPod(ctx, absent, rule, "train", "forged-1"), corev1.PodRunning, "10.9.9.8")

		Consistently(ctx, func(g Gomega) {
			written, err := gangConfigMap(ctx, target)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(written.Data).To(Equal(target.Data))
			g.Expect(written.Labels).To(BeEmpty())
			g.Expect(written.OwnerReferences).To(BeEmpty())

			_, err = gangConfigMap(ctx, absent)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the ConfigMap %s exists: %v", absent.Name, err)
		}).WithTimeout(2 * time.Second).Should(Succeed())
	})

	It("never adopts a ConfigMap with the name of the gang ConfigMap and no label and owner of the controller: the "+
		"ConfigMap stays as it is, and after its deletion the controller creates the gang ConfigMap",
		func(ctx SpecContext) {
			rule := startController(ctx)
			namespace := createNamespace(ctx)
			podGroup := createPodGroup(ctx, namespace, "train", 1)

			squatter := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace,
				Name: ConfigMapName("kubernetes-" + namespace + "-train")},
				Data: map[string]string{DataKeyPeers: "owned-by-user"}}
			Expect(env.Client.Create(ctx, squatter)).To(Succeed())

			setIP(ctx, createGangPod(ctx, squatter, rule, podGroup.Name, "worker-0"), corev1.PodRunning, "10.0.0.1")

			Consistently(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, squatter)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(Equal(squatter.Data))
				g.Expect(written.Labels).To(BeEmpty())
				g.Expect(written.OwnerReferences).To(BeEmpty())
			}).WithTimeout(2 * time.Second).Should(Succeed())

			Expect(env.Client.Delete(ctx, squatter)).To(Succeed())

			Eventually(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, squatter)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(HaveKeyWithValue(DataKeyPeers, "worker-0;10.0.0.1;0;"+gangCheck))
				g.Expect(written.Labels).To(Equal(map[string]string{v1alpha1.PreflightLabel: "true"}))
				g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
			}).WithTimeout(gangTimeout).Should(Succeed())
		})
})
