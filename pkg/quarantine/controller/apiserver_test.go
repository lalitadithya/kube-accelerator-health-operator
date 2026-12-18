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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The spec of the quarantine stage with --incidents-from-apiserver. The stage reads and records the Incidents of the
// apiserver. The apiserver runs in process with --serve-incidents, and keeps the Incidents in MongoDB. That is the
// replica set of MONGODB_URI, or a container that the spec starts with docker. The stage reads the policies, and reads
// and patches the Nodes, in the API server of envtest, as it does in a cluster. envtest has no aggregator, so the
// store connects to the apiserver directly.
var _ = Describe("The quarantine stage with the Incidents of the apiserver", func() {
	It("quarantines the node of an Incident of the apiserver, and records the quarantine in it", func(ctx SpecContext) {
		certDir := GinkgoT().TempDir()

		kubeconfig, err := apiservertesting.AddServerUser(ctx, env, certDir)
		Expect(err).NotTo(HaveOccurred())

		replicaSet, err := mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(replicaSet.Stop)

		server, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir,
			apiservertesting.Options{MongoDB: replicaSet}, "--serve-incidents")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(server.Stop)

		config, err := server.AdminConfig(ctx, env, "quarantine-admin")
		Expect(err).NotTo(HaveOccurred())

		// The client and the cache of the store have the scheme of --incidents-from-apiserver.
		scheme := kubeclient.NewScheme(true)
		apiserverClient, err := client.New(config, client.Options{Scheme: scheme})
		Expect(err).NotTo(HaveOccurred())

		incidents, err := cache.New(config, cache.Options{Scheme: scheme})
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

		breakers, err := LoadCircuitBreakers(ctx, policies, informers, env.Clientset, breakerNamespace)
		Expect(err).NotTo(HaveOccurred())

		reconciler := NewReconciler(datastore.NewKubernetesStore(incidents, apiserverClient), informers,
			env.Clientset.CoreV1().Nodes(), policies, breakers)

		// The first pass adds the finalizer of the stage, and the next pass quarantines the node. The queue of the
		// controller runs the passes after each write.
		incident := &v1alpha1.Incident{}
		Eventually(func(g Gomega) {
			syncInformers(ctx)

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
	})
})
