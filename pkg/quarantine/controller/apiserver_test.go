package controller

import (
	"context"
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// The spec of the stage with --incidents-from-apiserver, with the MongoDB of MONGODB_URI or of a container.
var _ = Describe("The quarantine stage with the Incidents of the apiserver", func() {
	It("quarantines the node of an Incident of the apiserver, and records the quarantine in it",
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

			incidentService, err := client.New(loopbackIdentity(config), client.Options{Scheme: scheme})
			Expect(err).NotTo(HaveOccurred())

			name := uniqueName("apiserver")
			createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("cordon", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			Expect(incidentService.Create(ctx, &v1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: v1alpha1.IncidentSpec{NodeMeta: nodeMetaOf(ctx, name), Incidents: []v1alpha1.IncidentEntry{
					checkFailure("GpuXidError", "gpu-0", true)}},
			})).To(Succeed())

			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())

			options := healthcache.Options(policies)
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

			nodeInformers := startCache(ctx, healthcache.Options(policies))

			stageClient, err := client.New(config, client.Options{Scheme: scheme,
				Cache: &client.CacheOptions{Reader: splitReader{incidents: incidents, nodes: nodeInformers}}})
			Expect(err).NotTo(HaveOccurred())

			breakers, err := LoadCircuitBreakers(ctx, policies, nodeInformers, env.Clientset, breakerNamespace)
			Expect(err).NotTo(HaveOccurred())

			reconciler := NewReconciler(stageClient, env.Clientset.CoreV1().Nodes(), policies, breakers,
				healthcache.NodeKeys(policies))

			incident := &v1alpha1.Incident{}
			Eventually(func(g Gomega) {
				syncCache(ctx, nodeInformers)

				_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())
				g.Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
					Not(BeNil()), HaveField("Status", metav1.ConditionTrue)))
			}).Should(Succeed())

			Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{
				Plan: &v1alpha1.QuarantinePlan{Operation: v1alpha1.QuarantineOperationQuarantine,
					Type: v1alpha1.IncidentTypeDeviceFailed, Cordon: &v1alpha1.Cordon{}},
				ObservedGeneration: incident.Generation}))
			Expect(incident.ManagedFields).To(ContainElement(And(HaveField("Manager", Name),
				HaveField("Subresource", "status"))))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		})
})

// loopbackIdentity returns a copy of config that acts as the loopback user of the apiserver, which writes Incidents.
func loopbackIdentity(config *rest.Config) *rest.Config {
	loopback := rest.CopyConfig(config)
	loopback.Impersonate = rest.ImpersonationConfig{UserName: user.APIServerUser,
		Groups: []string{user.SystemPrivilegedGroup}}

	return loopback
}
