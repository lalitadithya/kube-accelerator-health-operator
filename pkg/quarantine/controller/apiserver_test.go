package controller

import (
	"context"
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The spec of the stage with --incidents-from-apiserver, with the MongoDB of MONGODB_URI or of a container.
var _ = Describe("The quarantine stage with the Incidents of the apiserver", func() {
	It("quarantines the node of an Incident of the apiserver, and records the quarantine and the finalizer in it",
		func(ctx SpecContext) {
			certDir := GinkgoT().TempDir()

			kubeconfig, err := apiservertesting.AddServerUser(ctx, env, certDir)
			Expect(err).NotTo(HaveOccurred())

			replicaSet, err := mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(replicaSet.Stop)

			server, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir,
				apiservertesting.Options{MongoDB: replicaSet})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(server.Stop)

			config, err := server.AdminConfig(ctx, env, "quarantine-admin")
			Expect(err).NotTo(HaveOccurred())

			scheme := kubeclient.NewScheme(true)
			apiserverClient, err := client.New(config, client.Options{Scheme: scheme})
			Expect(err).NotTo(HaveOccurred())

			name := uniqueName("apiserver")
			createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("cordon", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			Expect(apiserverClient.Create(ctx, &v1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{
					checkFailure("GpuXidError", "gpu-0", true)}},
			})).To(Succeed())

			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())

			options := healthcache.QuarantineView(healthcache.QuarantineNodeKeys(policies))
			options.Scheme = scheme

			for obj := range options.ByObject {
				if _, ok := obj.(*v1alpha1.Incident); !ok {
					delete(options.ByObject, obj)
				}
			}
			incidents, err := cache.New(config, options)
			Expect(err).NotTo(HaveOccurred())

			cacheCtx, stopCache := context.WithCancel(context.WithoutCancel(ctx))
			cacheDone := make(chan error, 1)

			go func() {
				cacheDone <- incidents.Start(cacheCtx)
			}()

			DeferCleanup(func() {
				stopCache()
				Eventually(cacheDone).Should(Receive(Not(HaveOccurred())))
			})

			stageClient, err := client.New(config, client.Options{Scheme: scheme,
				Cache: &client.CacheOptions{Reader: incidents}})
			Expect(err).NotTo(HaveOccurred())

			nodeInformers := startCache(ctx, healthcache.QuarantineView(healthcache.QuarantineNodeKeys(policies)))

			breakers, err := LoadCircuitBreakers(ctx, policies, nodeInformers, env.Clientset, breakerNamespace)
			Expect(err).NotTo(HaveOccurred())

			reconciler := NewReconciler(stageClient, nodeInformers, env.Clientset.CoreV1().Nodes(), policies, breakers)

			incident := &v1alpha1.Incident{}
			Eventually(func(g Gomega) {
				syncCache(ctx, nodeInformers)

				_, err := reconciler.Reconcile(ctx, stage.IncidentRequest(name))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())
				g.Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
					Not(BeNil()), HaveField("Status", metav1.ConditionTrue)))
			}).Should(Succeed())

			Expect(incident.Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))
			Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
			Expect(incident.ManagedFields).To(ContainElement(And(HaveField("Manager", Name),
				HaveField("Subresource", "status"))))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

			Expect(reconciler.applyFinalizer(ctx, incident, false)).To(Succeed())
			Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())
			Expect(incident.Finalizers).NotTo(ContainElement(v1alpha1.QuarantineFinalizer))
		})
})
