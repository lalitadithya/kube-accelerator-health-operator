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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The spec of the quarantine stage with --incidents-from-apiserver. The stage reads and records the Incidents of the
// apiserver. The apiserver runs in process in the MongoDB mode, and keeps the Incidents in MongoDB. That is the
// replica set of MONGODB_URI, or a container that the spec starts with docker. The stage reads the policies, and reads
// and patches the Nodes, in the API server of envtest, as it does in a cluster. envtest has no aggregator, so the
// client of the stage connects to the apiserver directly.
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

			// The clients and the cache of the Incidents have the scheme of --incidents-from-apiserver.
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

			// The cache of the Incidents has the options of production for the Incidents. The apiserver serves only
			// the Incidents, so the cache has no options of the Nodes.
			options := CacheOptions(NodeKeys(policies))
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

			nodeInformers := startCache(ctx, CacheOptions(NodeKeys(policies)))

			breakers, err := LoadCircuitBreakers(ctx, policies, nodeInformers, env.Clientset, breakerNamespace)
			Expect(err).NotTo(HaveOccurred())

			reconciler := NewReconciler(stageClient, nodeInformers, env.Clientset.CoreV1().Nodes(), policies, breakers)

			// The first pass adds the finalizer of the stage, and the next pass quarantines the node. The queue of the
			// controller runs the passes after each write.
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

			// The removal of the finalizer is an apply to the Incident of the apiserver too.
			Expect(reconciler.applyFinalizer(ctx, incident, false)).To(Succeed())
			Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())
			Expect(incident.Finalizers).NotTo(ContainElement(v1alpha1.QuarantineFinalizer))
		})
})
