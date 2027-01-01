package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/gang"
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

// The stand-in PodGroups of a PodGroup scheduler, with the size of the gang in spec.minMember.
var (
	// standInPodGroups is the resource of the stand-in PodGroups.
	standInPodGroups = schema.GroupVersionResource{
		Group:    "scheduling.example.com",
		Version:  "v1alpha1",
		Resource: "podgroups",
	}
	// standInPodGroupKind is the kind of the stand-in PodGroups.
	standInPodGroupKind = standInPodGroups.GroupVersion().WithKind("PodGroup")
)

// standInPodGroupCRD returns the CRD of the stand-in PodGroups, which keeps each field of their spec.
func standInPodGroupCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: standInPodGroups.Resource + "." + standInPodGroups.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: standInPodGroups.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   standInPodGroups.Resource,
				Singular: "podgroup",
				Kind:     standInPodGroupKind.Kind,
				ListKind: standInPodGroupKind.Kind + "List",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    standInPodGroups.Version,
				Served:  true,
				Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type: "object",
						Properties: map[string]apiextensionsv1.JSONSchemaProps{
							"spec": {Type: "object", XPreserveUnknownFields: ptr.To(true)},
						},
					},
				},
			}},
		},
	}
}

// nativeGangs is the gang discovery of the native PodGroups of Kubernetes.
func nativeGangs() *incidentv1alpha1.GangDiscovery {
	return &incidentv1alpha1.GangDiscovery{
		Type:    incidentv1alpha1.GangDiscoveryKubernetes,
		Timeout: metav1.Duration{Duration: 10 * time.Minute},
	}
}

// startController runs the preflight controller for a rule with the gang discovery in a new policy, and returns it.
func startController(ctx context.Context, discovery *incidentv1alpha1.GangDiscovery) string {
	GinkgoHelper()

	everyPod := incidentv1alpha1.Rule{Kind: incidentv1alpha1.RuleKindPod, Expression: "true"}
	policy := &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "gangs-" + utilrand.String(6)},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{{
				Name:          gangRule,
				Trigger:       incidentv1alpha1.LifecycleTriggerPreflight,
				Match:         incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{everyPod}},
				Tests:         []incidentv1alpha1.ValidationTestReference{{Name: gangCheck}},
				GangDiscovery: discovery,
			}},
		},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, policy)).To(Succeed()) })

	policies, err := lifecyclepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	discoverers, err := gang.NewDiscoverers(policies)
	Expect(err).NotTo(HaveOccurred())

	options := env.ManagerOptions()
	options.Cache = healthcache.OptionsFor(healthcache.NewPruningKeys(), nil, nil)

	mgr, err := env.NewManager(options, serviceAccount)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).Error().NotTo(HaveOccurred())

	reconciler := NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetRESTMapper(), discoverers)
	Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).
			WithTimeout(gangTimeout).
			Should(BeClosed())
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
		Spec: schedulingv1beta1.PodGroupSpec{
			SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: minCount},
			},
		},
	}
	Expect(env.Client.Create(ctx, podGroup)).To(Succeed())

	return podGroup
}

// createStandInPodGroup creates the stand-in PodGroup name of the namespace, a gang of minMember pods with members.
func createStandInPodGroup(ctx context.Context, namespace, name string, minMember int64, members []any) {
	GinkgoHelper()

	podGroup := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{"minMember": minMember, "members": members},
		},
	}
	podGroup.SetGroupVersionKind(standInPodGroupKind)
	podGroup.SetNamespace(namespace)
	podGroup.SetName(name)
	Expect(env.Client.Create(ctx, podGroup)).To(Succeed())
}

// createGangPod creates the pod name of the PodGroup with the label, the records and the gang volume of configMap.
func createGangPod(ctx context.Context, configMap *corev1.ConfigMap, rule, podGroup, name string) *corev1.Pod {
	GinkgoHelper()

	pod := webhookPod(configMap, rule, podGroup, name)
	Expect(env.Client.Create(ctx, pod)).To(Succeed())

	return pod
}

// webhookPod returns the pod name of the PodGroup with the label, the records and the gang volume of configMap.
func webhookPod(configMap *corev1.ConfigMap, rule, podGroup, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: configMap.Namespace,
			Labels:    map[string]string{incidentv1alpha1.PreflightLabel: "true"},
			Annotations: map[string]string{
				incidentv1alpha1.PreflightRuleAnnotation:     rule,
				incidentv1alpha1.PreflightPodGroupAnnotation: podGroup,
				incidentv1alpha1.PreflightChecksAnnotation:   gangCheck,
			},
		},
		Spec: corev1.PodSpec{
			NodeName:        "node-" + name,
			SchedulingGroup: &corev1.PodSchedulingGroup{PodGroupName: ptr.To(podGroup)},
			Containers:      []corev1.Container{{Name: "train", Image: "train:1.0"}},
			Volumes: []corev1.Volume{{
				Name: healthcache.GangConfigVolumeName,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: configMap.Name},
						Optional:             ptr.To(true),
					},
				},
			}},
		},
	}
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
	return metav1.OwnerReference{
		APIVersion: schedulingv1beta1.SchemeGroupVersion.String(),
		Kind:       "PodGroup",
		Name:       podGroup.Name,
		UID:        podGroup.UID,
	}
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
		"with their ranks, their checks and the IP of rank 0",
		func(ctx SpecContext) {
			rule := startController(ctx, nativeGangs())
			namespace := createNamespace(ctx)
			podGroup := createPodGroup(ctx, namespace, "train", 2)
			gangID := "kubernetes-" + namespace + "-train"
			configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: gang.ConfigMapName(gangID)}}

			second := createGangPod(ctx, configMap, rule, podGroup.Name, "worker-1")
			first := createGangPod(ctx, configMap, rule, podGroup.Name, "worker-0")

			Eventually(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, configMap)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(Equal(map[string]string{
					gang.DataKeyExpectedCount: "2",
					gang.DataKeyMasterPort:    "29500",
					gang.DataKeyPeers:         "",
					gang.DataKeyMasterAddr:    "",
					gang.DataKeyGangID:        gangID,
				}))
				g.Expect(written.Labels).To(Equal(map[string]string{incidentv1alpha1.PreflightLabel: "true"}))
				g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
			}).
				WithTimeout(gangTimeout).
				Should(Succeed(), "the pods have no IP")

			setIP(ctx, second, corev1.PodRunning, "10.0.0.2")

			Eventually(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, configMap)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(HaveKeyWithValue(gang.DataKeyPeers, "worker-1;10.0.0.2;0;"+gangCheck))
				g.Expect(written.Data).To(HaveKeyWithValue(gang.DataKeyMasterAddr, "10.0.0.2"))
			}).
				WithTimeout(gangTimeout).
				Should(Succeed(), "one pod has an IP")

			setIP(ctx, first, corev1.PodPending, "10.0.0.1")

			Eventually(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, configMap)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(Equal(map[string]string{
					gang.DataKeyExpectedCount: "2",
					gang.DataKeyMasterPort:    "29500",
					gang.DataKeyPeers:         "worker-0;10.0.0.1;0;" + gangCheck + "\nworker-1;10.0.0.2;1;" + gangCheck,
					gang.DataKeyMasterAddr:    "10.0.0.1",
					gang.DataKeyGangID:        gangID,
				}))
				g.Expect(written.Labels).To(Equal(map[string]string{incidentv1alpha1.PreflightLabel: "true"}))
				g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
			}).
				WithTimeout(gangTimeout).
				Should(Succeed(), "both pods have an IP")
		})

	It("creates no gang ConfigMap while the PodGroup of the gang is absent, and creates it with the PodGroup as "+
		"owner once the PodGroup exists",
		func(ctx SpecContext) {
			rule := startController(ctx, nativeGangs())
			namespace := createNamespace(ctx)
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: namespace,
					Name:      gang.ConfigMapName("kubernetes-" + namespace + "-train"),
				},
			}

			setIP(ctx, createGangPod(ctx, configMap, rule, "train", "worker-0"), corev1.PodRunning, "10.0.0.1")

			Consistently(ctx, func() error {
				_, err := gangConfigMap(ctx, configMap)

				return err
			}).
				WithTimeout(2*time.Second).
				Should(Satisfy(apierrors.IsNotFound), "the size of a gang comes only from its PodGroup")

			podGroup := createPodGroup(ctx, namespace, "train", 1)

			Eventually(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, configMap)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(HaveKeyWithValue(gang.DataKeyExpectedCount, "1"))
				g.Expect(written.Data).To(HaveKeyWithValue(gang.DataKeyPeers, "worker-0;10.0.0.1;0;"+gangCheck))
				g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
			}).
				WithTimeout(gangTimeout).
				Should(Succeed())
		})

	// NVSentinel: preflight/pkg/controller/gang_controller_test.go: TestGangController_Reconcile/pod not belonging to gang is skipped
	It("never writes a ConfigMap that it does not own: not the ConfigMap that the gang volume of a pod names, when "+
		"it is not the gang ConfigMap of the PodGroup of the pod or the pod has no label of the webhook, and not a "+
		"ConfigMap with the name of the gang ConfigMap and no label and owner of the controller, until its deletion",
		func(ctx SpecContext) {
			rule := startController(ctx, nativeGangs())
			namespace := createNamespace(ctx)
			createPodGroup(ctx, namespace, "train", 1)
			podGroup := createPodGroup(ctx, namespace, "serve", 1)

			target := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "app-config", Namespace: namespace},
				Data:       map[string]string{gang.DataKeyPeers: "owned-by-operator", "settings": "keep"},
			}
			Expect(env.Client.Create(ctx, target)).To(Succeed())

			squatter := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: namespace,
					Name:      gang.ConfigMapName("kubernetes-" + namespace + "-" + podGroup.Name),
				},
				Data: map[string]string{gang.DataKeyPeers: "owned-by-user"},
			}
			Expect(env.Client.Create(ctx, squatter)).To(Succeed())

			absent := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "app-config-next", Namespace: namespace}}
			trainGang := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: namespace,
					Name:      gang.ConfigMapName("kubernetes-" + namespace + "-train"),
				},
			}

			setIP(ctx, createGangPod(ctx, target, rule, "train", "forged-0"), corev1.PodRunning, "10.9.9.9")
			setIP(ctx, createGangPod(ctx, absent, rule, "train", "forged-1"), corev1.PodRunning, "10.9.9.8")

			unlabelled := webhookPod(trainGang, rule, "train", "unlabelled-0")
			unlabelled.Labels = nil
			Expect(env.Client.Create(ctx, unlabelled)).To(Succeed())
			setIP(ctx, unlabelled, corev1.PodRunning, "10.9.9.7")

			setIP(ctx, createGangPod(ctx, squatter, rule, podGroup.Name, "worker-0"), corev1.PodRunning, "10.0.0.1")

			Consistently(ctx, func(g Gomega) {
				for _, kept := range []*corev1.ConfigMap{target, squatter} {
					written, err := gangConfigMap(ctx, kept)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(written.Data).To(Equal(kept.Data))
					g.Expect(written.Labels).To(BeEmpty())
					g.Expect(written.OwnerReferences).To(BeEmpty())
				}

				for _, notCreated := range []*corev1.ConfigMap{absent, trainGang} {
					_, err := gangConfigMap(ctx, notCreated)
					g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the ConfigMap %s exists: %v", notCreated.Name, err)
				}
			}).
				WithTimeout(2 * time.Second).
				Should(Succeed())
			Eventually(ctx, func() ([]string, error) {
				return env.EventReasons(ctx, namespace, target.Name, corev1.EventTypeWarning)
			}).Should(ContainElement(eventReason), "the Warning Event of the failed reconcile")

			Expect(env.Client.Delete(ctx, squatter)).To(Succeed())

			Eventually(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, squatter)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(HaveKeyWithValue(gang.DataKeyPeers, "worker-0;10.0.0.1;0;"+gangCheck))
				g.Expect(written.Labels).To(Equal(map[string]string{incidentv1alpha1.PreflightLabel: "true"}))
				g.Expect(written.OwnerReferences).To(ConsistOf(ownedBy(podGroup)))
			}).
				WithTimeout(gangTimeout).
				Should(Succeed())
		})

	It("reads the size of a gang of a PodGroup scheduler with minCountExpr, and creates no gang ConfigMap while "+
		"minCountExpr goes over the cost limit of CEL on the PodGroup",
		func(ctx SpecContext) {
			discovery := &incidentv1alpha1.GangDiscovery{
				Type:           incidentv1alpha1.GangDiscoveryPodGroup,
				Timeout:        metav1.Duration{Duration: 10 * time.Minute},
				Name:           "stand-in",
				AnnotationKeys: []string{"example.com/pod-group"},
				PodGroupGVR: &incidentv1alpha1.GroupVersionResource{
					Group:    standInPodGroups.Group,
					Version:  standInPodGroups.Version,
					Resource: standInPodGroups.Resource,
				},
				MinCountExpr: "podGroup.spec.members.exists(a, podGroup.spec.members.exists(b, a == b + 1000)) ? 0 : " +
					"podGroup.spec.minMember",
			}
			rule := startController(ctx, discovery)
			namespace := createNamespace(ctx)

			members := make([]any, 0, 500)
			for i := range int64(500) {
				members = append(members, i*1000*1000)
			}

			createStandInPodGroup(ctx, namespace, "small", 1, members[:2])
			createStandInPodGroup(ctx, namespace, "large", 1, members)

			small := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: namespace,
					Name:      gang.ConfigMapName("stand-in-" + namespace + "-small"),
				},
			}
			large := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: namespace,
					Name:      gang.ConfigMapName("stand-in-" + namespace + "-large"),
				},
			}

			setIP(ctx, createGangPod(ctx, small, rule, "small", "small-0"), corev1.PodRunning, "10.0.0.1")
			setIP(ctx, createGangPod(ctx, large, rule, "large", "large-0"), corev1.PodRunning, "10.0.0.2")

			Eventually(ctx, func(g Gomega) {
				written, err := gangConfigMap(ctx, small)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(written.Data).To(HaveKeyWithValue(gang.DataKeyExpectedCount, "1"))
			}).
				WithTimeout(gangTimeout).
				Should(Succeed())

			Consistently(ctx, func() error {
				_, err := gangConfigMap(ctx, large)

				return err
			}).
				WithTimeout(2*time.Second).
				Should(Satisfy(apierrors.IsNotFound), "minCountExpr costs too much on the PodGroup large")
		})
})
