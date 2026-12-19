package ttl

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// testTTL is the TTL of the specs.
const testTTL = 24 * time.Hour

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// openFailure is an open failure of the node named node, as the incident service records it.
func openFailure(node string) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{
		Type:    v1alpha1.IncidentTypeNodeFailed,
		Status:  metav1.ConditionTrue,
		Message: "e2e reported DeviceFellOffBus",
		Impact: []v1alpha1.Impact{{
			Selector:       v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
			Reasons:        []string{"DeviceFellOffBus"},
		}},
	}
}

// resolvedFailure is the failure of openFailure after the incident service resolved it.
func resolvedFailure() v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionFalse,
		Message: "Resolved"}
}

// createNode creates the Node named name, and deletes it after the spec.
func createNode(ctx context.Context, name string) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).
			To(Succeed())
	})

	return node
}

// deleteNode deletes the Node named name. A Node with no finalizer goes at once.
func deleteNode(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &corev1.Node{}))).To(BeTrue())
}

// createIncident creates the Incident of the node named name with the UID of the Node and the failures, as the incident
// service does. An empty nodeUID is an Incident that another writer created with no UID. The cleanup removes the
// finalizers of the Incident and deletes it.
func createIncident(ctx context.Context, name string, nodeUID types.UID,
	entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.IncidentSpec{Incidents: entries, NodeUID: nodeUID},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		removeFinalizers(ctx, name)
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{
			Name: name}}))).To(Succeed())
	})

	return incident
}

// removeFinalizers removes every finalizer of the Incident named name.
func removeFinalizers(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(client.IgnoreNotFound(env.Client.Patch(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}},
		client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))).To(Succeed())
}

// markDeleted deletes the Incident named name while the finalizer of the quarantine stage keeps it, as for a
// quarantine that holds. The cleanup of the Incident removes the finalizer.
func markDeleted(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, v1alpha1.QuarantineFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
}

// setFailures replaces the failures of the Incident named name, as the incident service does.
func setFailures(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// recordQuarantine records the condition Quarantined of the Incident named name with status and reason, as the
// quarantine stage does.
func recordQuarantine(ctx context.Context, name string, status metav1.ConditionStatus, reason string) {
	GinkgoHelper()

	var section *v1alpha1.QuarantineStatus
	if status == metav1.ConditionTrue || reason == v1alpha1.ReasonPaused {
		section = &v1alpha1.QuarantineStatus{Cordoned: true}
	}

	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, "quarantine", &v1alpha1.IncidentStatus{Quarantine: section},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// gone reports whether the API server has no Incident named name.
func gone(ctx context.Context, name string) bool {
	GinkgoHelper()

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{})
	if apierrors.IsNotFound(err) {
		return true
	}

	Expect(err).NotTo(HaveOccurred())

	return false
}

// clockAt returns a fake clock at the given age of the Incident named name.
func clockAt(ctx context.Context, name string, age time.Duration) *testingclock.FakePassiveClock {
	GinkgoHelper()

	return testingclock.NewFakePassiveClock(getIncident(ctx, name).CreationTimestamp.Add(age))
}

// newReconciler returns the reconciler of the TTL controller, wired as the controller-manager wires it: it reads and
// deletes with c, which reads a cache, and confirms a gone Node with reads from the API server. clk gives the time.
func newReconciler(c client.Client, clk *testingclock.FakePassiveClock) *Reconciler {
	return NewReconciler(c, env.Client, testTTL, clk)
}

// synced waits until reader has the Incident and the Node named name as the API server has them.
func synced(ctx context.Context, reader client.Reader, name string) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		g.Expect(versionOf(ctx, g, reader, name, &v1alpha1.Incident{})).
			To(Equal(versionOf(ctx, g, env.Client, name, &v1alpha1.Incident{})))
		g.Expect(versionOf(ctx, g, reader, name, nodeMetadata())).
			To(Equal(versionOf(ctx, g, env.Client, name, nodeMetadata())))
	}).Should(Succeed())
}

// versionOf returns the UID and the resourceVersion of the object named name that reader has, or "" when it has none.
func versionOf(ctx context.Context, g Gomega, reader client.Reader, name string, obj client.Object) string {
	err := reader.Get(ctx, client.ObjectKey{Name: name}, obj)
	if apierrors.IsNotFound(err) {
		return ""
	}

	g.Expect(err).NotTo(HaveOccurred())

	return string(obj.GetUID()) + "/" + obj.GetResourceVersion()
}

// nodeMetadata returns an empty object for a read of the metadata of a Node.
func nodeMetadata() *metav1.PartialObjectMetadata {
	node := &metav1.PartialObjectMetadata{}
	node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	return node
}

// pass runs one pass of r for the Incident named name, after the cache of the suite has the objects of the API server.
func pass(ctx context.Context, r *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	synced(ctx, informers, name)

	result, err := r.Reconcile(ctx, stage.IncidentRequest(name))
	Expect(err).NotTo(HaveOccurred())

	return result
}

// frozenCache returns a cache that has the Incident and the Node named name as the API server has them now, and then
// stops. It lags behind each later change, as a cache does before it gets an event. A stopped cache still serves its
// objects.
func frozenCache(ctx context.Context, name string) cache.Cache {
	GinkgoHelper()

	frozen, err := cache.New(env.Config, cacheOptions())
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- frozen.Start(cacheCtx)
	}()

	Expect(frozen.WaitForCacheSync(cacheCtx)).To(BeTrue())
	synced(ctx, frozen, name)

	stop()
	Eventually(done).Should(Receive(Not(HaveOccurred())))

	return frozen
}

// clientOf returns a client that reads reader, and writes to the API server.
func clientOf(reader client.Reader) client.WithWatch {
	GinkgoHelper()

	c, err := client.NewWithWatch(env.Config, client.Options{Scheme: env.Scheme,
		Cache: &client.CacheOptions{Reader: reader}})
	Expect(err).NotTo(HaveOccurred())

	return c
}
