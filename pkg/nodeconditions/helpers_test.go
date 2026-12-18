package nodeconditions

import (
	"context"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The reasons and the actions of the failures of the specs.
const (
	fellOffBus   = "DeviceFellOffBus"
	doubleBitECC = "GpuDoubleBitEccError"
	thermal      = "ThermalLimitReached"
	reboot       = "REBOOT"
	reset        = "COMPONENT_RESET"
)

// kubeletManager is the field manager of the writes of the kubelet in the specs.
const kubeletManager = "kubelet"

// start is the time of the fake clocks of the specs. The API server keeps the times of a condition in seconds.
var start = time.Date(2026, time.December, 17, 10, 0, 0, 0, time.UTC)

// at matches a time of a condition at the instant t. The API server returns the times in the local time zone.
func at(t time.Time) gomegatypes.GomegaMatcher {
	return HaveField("Time", BeTemporally("==", t))
}

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// nodeImpact is the impact of a failure of the node named node, with a reboot as recovery, as the incident service
// records it.
func nodeImpact(node string, reasons ...string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Selector:       v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot}},
		Reasons:        reasons,
	}
}

// gpuImpact is the impact of a failure of the GPU gpu, with a reset of the GPU as recovery.
func gpuImpact(gpu string, reasons ...string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Selector:       v1alpha1.EntitySelector{Kind: "GPU", Match: gpu},
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset}},
		Reasons:        reasons,
	}
}

// openEntry is an open failure of the given type with the impacts, as the incident service records it.
func openEntry(incidentType v1alpha1.IncidentType, impacts ...v1alpha1.Impact) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: incidentType, Status: metav1.ConditionTrue, Message: "e2e reported a failure",
		Impact: impacts}
}

// resolvedEntry is a failure of the given type after the incident service resolved it.
func resolvedEntry(incidentType v1alpha1.IncidentType) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: incidentType, Status: metav1.ConditionFalse, Message: "Resolved"}
}

// nodeFailure is an open failure of the node named node: the GPU fell off the bus, and the recovery is a reboot.
func nodeFailure(node string) v1alpha1.IncidentEntry {
	return openEntry(v1alpha1.IncidentTypeNodeFailed, nodeImpact(node, fellOffBus))
}

// createNode creates the Node named name, and sets its condition Ready as its kubelet does. It deletes the Node after
// the spec.
func createNode(ctx context.Context, name string) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).
			To(Succeed())
	})

	node.Status.Conditions = []corev1.NodeCondition{{
		Type: corev1.NodeReady, Status: corev1.ConditionTrue, Reason: "KubeletReady",
		Message: "kubelet is posting ready status", LastHeartbeatTime: metav1.NewTime(start),
		LastTransitionTime: metav1.NewTime(start),
	}}
	Expect(env.Client.Status().Update(ctx, node, client.FieldOwner(kubeletManager))).To(Succeed())

	return node
}

// deleteNode deletes the Node named name. A Node with no finalizer goes at once.
func deleteNode(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &corev1.Node{}))).To(BeTrue())
}

// getNode reads the Node named name from the API server.
func getNode(ctx context.Context, name string) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	return node
}

// conditionOf returns the condition of the given type of the Node named name, from the API server, or nil.
func conditionOf(ctx context.Context, name string, conditionType v1alpha1.IncidentType) *corev1.NodeCondition {
	GinkgoHelper()

	return findCondition(getNode(ctx, name).Status.Conditions, corev1.NodeConditionType(conditionType))
}

// typesOf returns the types of the conditions of the Node named name, from the API server.
func typesOf(ctx context.Context, name string) []corev1.NodeConditionType {
	GinkgoHelper()

	var conditionTypes []corev1.NodeConditionType
	for _, condition := range getNode(ctx, name).Status.Conditions {
		conditionTypes = append(conditionTypes, condition.Type)
	}

	return conditionTypes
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

// setFailures replaces the failures of the Incident named name, as the incident service does.
func setFailures(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// deleteIncident deletes the Incident named name. The finalizer of the controller keeps it until the undo.
func deleteIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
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

// newClock returns a fake clock at the start time of the specs.
func newClock() *testingclock.FakePassiveClock {
	return testingclock.NewFakePassiveClock(start)
}

// newReconciler returns the reconciler of the controller, wired as the controller-manager wires it: it reads and writes
// with c, which reads a cache, and confirms with reads from the API server. clk gives the times.
func newReconciler(c client.Client, clk *testingclock.FakePassiveClock) *Reconciler {
	return NewReconciler(c, env.Client, clk)
}

// synced waits until reader has the Incident and the Node named name as the API server has them.
func synced(ctx context.Context, reader client.Reader, name string) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		g.Expect(versionOf(ctx, g, reader, name, &v1alpha1.Incident{})).
			To(Equal(versionOf(ctx, g, env.Client, name, &v1alpha1.Incident{})))
		g.Expect(versionOf(ctx, g, reader, name, &corev1.Node{})).
			To(Equal(versionOf(ctx, g, env.Client, name, &corev1.Node{})))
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

// pass runs one pass of r for the Incident named name, after the cache of the suite has the objects of the API server.
func pass(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	synced(ctx, informers, name)

	result, err := r.Reconcile(ctx, stage.IncidentRequest(name))
	Expect(err).NotTo(HaveOccurred())
	Expect(result).To(Equal(reconcile.Result{}))
}

// applied runs the two passes of a new Incident: the first adds the finalizer, and the second applies the conditions.
func applied(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	pass(ctx, r, name)
	Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))
	pass(ctx, r, name)
}

// writes counts the writes of a client: the applies to the status of the Nodes, and the applies to the Incidents.
type writes struct {
	nodes     atomic.Int32
	incidents atomic.Int32
}

// countWrites returns a client that writes with c, and counts its writes in w.
func countWrites(c client.WithWatch, w *writes) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration,
			opts ...client.ApplyOption) error {
			w.incidents.Add(1)

			return c.Apply(ctx, obj, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, subResource string, obj runtime.ApplyConfiguration,
			opts ...client.SubResourceApplyOption) error {
			w.nodes.Add(1)

			return c.SubResource(subResource).Apply(ctx, obj, opts...)
		},
	})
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
