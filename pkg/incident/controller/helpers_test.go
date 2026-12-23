package controller

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The agents of the faults of the specs: the service accounts of their tokens, as namespace/name.
const (
	// gpuMonitor is the agent of the faults of the GPUs.
	gpuMonitor = "monitors/gpu-monitor"
	// nodeMonitor is the agent of the faults of the node.
	nodeMonitor = "monitors/node-monitor"
	// controllerAgent is the agent of the copies: the service account of the controller.
	controllerAgent = "kube-accelerator-health-operator/incident-controller"
)

// The reasons of the faults of the specs.
const (
	// fellOffBus is the reason of a GPU that fell off the bus, which the node monitor reports for the node.
	fellOffBus = "DeviceFellOffBus"
	// doubleBitECC is the reason of a double-bit ECC error of a GPU.
	doubleBitECC = "GpuDoubleBitEccError"
	// xidError is an XID error of a GPU.
	xidError = "GpuXidError"
	// kernelPanic is a kernel panic of the node.
	kernelPanic = "KernelPanic"
	// thermal is a node at its thermal limit.
	thermal = "ThermalLimitReached"
	// pcieDown is a PCIe link of the node that is down.
	pcieDown = "PcieLinkDown"
)

// The recovery actions of the faults of the specs.
const (
	// reset is the reset of a GPU.
	reset = "COMPONENT_RESET"
	// reboot is the reboot of the node.
	reboot = "REBOOT"
	// fieldDiag runs the field diagnostics of a GPU.
	fieldDiag = "RUN_FIELDDIAG"
	// contactSupport asks the support to repair the node.
	contactSupport = "CONTACT_SUPPORT"
)

// The validation tests that an agent asks for.
const (
	// dcgmDiag is the diagnostic of DCGM.
	dcgmDiag = "dcgm-diag"
	// ncclTest is a test of NCCL, which a later report of a fault asks for.
	ncclTest = "nccl-test"
)

// The field managers of the other writers of the specs.
const (
	// kubeletManager is the field manager of the writes of the kubelet.
	kubeletManager = "kubelet"
	// remediationStage is the field manager of the condition Remediated: the remediation stage.
	remediationStage = "remediation"
	// holdFinalizer keeps a deleted Incident, as the finalizer of another owner does.
	holdFinalizer = "example.com/hold"
)

// testTTL is the TTL of the specs.
const testTTL = 24 * time.Hour

// goneNodeUID is the UID in the nodeMeta of an Incident whose Node the spec does not create.
const goneNodeUID types.UID = "uid-of-a-gone-node"

// start is the time of the fake clocks of the condition specs: before each Incident, in whole seconds.
var start = time.Now().UTC().Truncate(time.Second)

// at matches a time of a condition at the instant t, in any time zone, because the API server returns local times.
func at(t time.Time) gomegatypes.GomegaMatcher {
	return HaveField("Time", BeTemporally("==", t))
}

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// nodeImpact is an open fault of the node with the reason and a reboot, from an incident with no tests.
func nodeImpact(reason string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Reason:         reason,
		Agent:          nodeMonitor,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot}},
	}
}

// gpuImpact is an open fault of the GPU gpu with the reason and a reset of the GPU, from an incident with no tests.
func gpuImpact(gpu, reason string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Entity:         v1alpha1.EntityOf(v1alpha1.EntitySelector{Kind: "gpu", Match: gpu}),
		Reason:         reason,
		Agent:          gpuMonitor,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset}},
	}
}

// widerLadder is an open fault of the GPU gpu with the reason, whose ladder also has steps on the node after the reset.
func widerLadder(gpu, reason string) v1alpha1.Impact {
	impact := gpuImpact(gpu, reason)
	impact.RecoveryLadder = append(impact.RecoveryLadder, v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode,
		Action: reboot}, v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeDevice, Action: fieldDiag},
		v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: contactSupport})

	return impact
}

// copyOf returns the copy of an widerLadder impact as the controller writes it: its agent, and no device step.
func copyOf(impact v1alpha1.Impact) v1alpha1.Impact {
	impact.Agent = controllerAgent
	impact.RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot},
		{Scope: v1alpha1.ScopeNode, Action: contactSupport}}

	return impact
}

// escalation returns the Escalation request of impact in the entry of the type, as the remediation stage writes it.
func escalation(entryType v1alpha1.IncidentType, impact v1alpha1.Impact) v1alpha1.StageRequest {
	return v1alpha1.StageRequest{Type: v1alpha1.StageRequestEscalation, IncidentType: entryType, Agent: impact.Agent,
		Entity: impact.Entity, Reason: impact.Reason}
}

// withTests returns impact as the API server records it for an incident with validation tests.
func withTests(impact v1alpha1.Impact) v1alpha1.Impact {
	impact.ValidationTests = []string{dcgmDiag}

	return impact
}

// resolvedImpact returns impact after the end of its fault.
func resolvedImpact(impact v1alpha1.Impact) v1alpha1.Impact {
	impact.Resolved = true

	return impact
}

// resolved returns entry with each impact resolved, as the incident service records the end of each fault.
func resolved(entry v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	entry.Impact = slices.Clone(entry.Impact)
	for i := range entry.Impact {
		entry.Impact[i] = resolvedImpact(entry.Impact[i])
	}

	return entry
}

// nodeEntry is a failure of the given type of the node named node with the impacts, as the API server records it.
func nodeEntry(entryType v1alpha1.IncidentType, node string, impacts ...v1alpha1.Impact) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: entryType,
		Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}, Impact: impacts}
}

// deviceEntry is a failure of the given device type with the impacts, as the API server records it.
func deviceEntry(entryType v1alpha1.IncidentType, impacts ...v1alpha1.Impact) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: entryType, Impact: impacts}
}

// nodeFailure is an open failure of the node named node: the GPU fell off the bus, and the recovery is a reboot.
func nodeFailure(node string) v1alpha1.IncidentEntry {
	return nodeEntry(v1alpha1.IncidentTypeNodeFailed, node, nodeImpact(fellOffBus))
}

// validatedFailure is an open failure of the type with one fault from an incident with validation tests.
func validatedFailure(entryType v1alpha1.IncidentType, node string) v1alpha1.IncidentEntry {
	if entryType == v1alpha1.IncidentTypeDeviceFailed || entryType == v1alpha1.IncidentTypeDeviceDegraded {
		return deviceEntry(entryType, withTests(gpuImpact("GPU-0", xidError)))
	}

	return nodeEntry(entryType, node, withTests(nodeImpact(kernelPanic)))
}

// createNode creates the Node named name with the condition Ready of its kubelet, and deletes it after the spec.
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

// createIncident creates the Incident of the Node named name with nodeUID and entries, and deletes it after the spec.
func createIncident(ctx context.Context, name string, nodeUID types.UID,
	entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{Incidents: entries,
			NodeMeta: &v1alpha1.NodeMeta{Name: name, UID: nodeUID}},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		key := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, key,
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, key))).To(Succeed())
	})

	return incident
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

// setFailures replaces the failures of the Incident named name, as the incident service does.
func setFailures(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// setPaused sets responsePaused of the Incident named name to paused, as a user does.
func setPaused(ctx context.Context, name string, paused bool) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Spec.ResponsePaused = paused
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// deleteIncident deletes the Incident named name. The finalizer of the controller keeps it until the undo.
func deleteIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
}

// markDeleted deletes the Incident named name while the finalizer of another owner keeps it.
func markDeleted(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, holdFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
}

// recordQuarantine records the condition Quarantined of the Incident named name, as the quarantine stage does.
func recordQuarantine(ctx context.Context, name string, status metav1.ConditionStatus, reason string) {
	GinkgoHelper()

	section := &v1alpha1.QuarantineStatus{Plan: &v1alpha1.QuarantinePlan{
		Operation: v1alpha1.QuarantineOperationQuarantine, Cordon: &v1alpha1.Cordon{}}}
	if reason == v1alpha1.ReasonUnquarantined {
		section.Plan.Operation = v1alpha1.QuarantineOperationUnquarantine
	}

	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, "quarantine", &v1alpha1.IncidentStatus{Quarantine: section},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// stageManagers are the field managers of the stage conditions: the stages that write them.
var stageManagers = map[string]string{
	v1alpha1.ConditionQuarantined: "quarantine", v1alpha1.ConditionDrained: "drainer",
	v1alpha1.ConditionLogCollected: "logcollector", v1alpha1.ConditionRemediated: remediationStage,
}

// recordStage records conditionType with the reason at generation in the Incident named name, as its stage does.
func recordStage(ctx context.Context, name, conditionType, reason string, generation int64) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == v1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)
	condition := v1alpha1.StageCondition(incident, conditionType, status, reason, "set by the spec")
	condition.ObservedGeneration = generation

	_, err := stage.Record(ctx, env.Client, incident, stageManagers[conditionType], &v1alpha1.IncidentStatus{},
		condition)
	Expect(err).NotTo(HaveOccurred())
}

// stateOf returns the value of the state label of the Node named name, from the API server, or "" with no label.
func stateOf(ctx context.Context, name string) v1alpha1.NodeState {
	GinkgoHelper()

	return v1alpha1.NodeState(getNode(ctx, name).Labels[v1alpha1.NodeStateLabel])
}

// recordAt records the condition conditionType of the stage owner in the Incident named name, with transition time at.
func recordAt(ctx context.Context, name, owner, conditionType string, at time.Time) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	condition := v1alpha1.StageCondition(incident, conditionType, metav1.ConditionTrue, v1alpha1.ReasonInProgress,
		"set by the spec")
	condition.LastTransitionTime = metav1.NewTime(at)

	_, err := stage.Record(ctx, env.Client, incident, owner, &v1alpha1.IncidentStatus{}, condition)
	Expect(err).NotTo(HaveOccurred())
}

// recordRemediated records Remediated with the reason at the generation of the Incident named name, as the stage does.
func recordRemediated(ctx context.Context, name, reason string) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == v1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, remediationStage, &v1alpha1.IncidentStatus{},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// recordRequests records the requests and Remediated with the reason in the Incident named name, as the stage does.
func recordRequests(ctx context.Context, name, reason string, requests ...v1alpha1.StageRequest) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == v1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, remediationStage, &v1alpha1.IncidentStatus{
		Remediation: &v1alpha1.RemediationStatus{ObservedGeneration: incident.Generation, Requests: requests}},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// report applies the entries to the Incident named name as their agent with force, as the API server applies a call.
func report(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) error {
	incident := &v1alpha1.Incident{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
		return err
	}

	_, err := kubeclient.ApplySpec(ctx, env.Client, incident, &v1alpha1.IncidentSpec{Incidents: entries},
		entries[0].Impact[0].Agent, false)

	return err
}

// impactOf returns the impact of the entry type with the key of impact in the Incident named name.
func impactOf(ctx context.Context, name string, entryType v1alpha1.IncidentType,
	impact v1alpha1.Impact) v1alpha1.Impact {
	GinkgoHelper()

	for _, entry := range getIncident(ctx, name).Spec.Incidents {
		if entry.Type != entryType {
			continue
		}

		for _, stored := range entry.Impact {
			if stored.Entity == impact.Entity && stored.Reason == impact.Reason && stored.Agent == impact.Agent {
				return stored
			}
		}
	}

	Fail(fmt.Sprintf("the Incident %s has no impact %q %q %q in the entry %s", name, impact.Entity, impact.Reason,
		impact.Agent, entryType))

	return v1alpha1.Impact{}
}

// ownedFields returns the leaf fields of incident that the resolves of the controller own, as paths.
func ownedFields(incident *v1alpha1.Incident) []string {
	GinkgoHelper()

	var fields []string

	for _, entry := range incident.ManagedFields {
		if entry.Manager != Name {
			continue
		}

		Expect(entry.Operation).To(Equal(metav1.ManagedFieldsOperationApply))
		Expect(entry.Subresource).To(BeEmpty())

		set := &fieldpath.Set{}
		Expect(set.FromJSON(bytes.NewReader(entry.FieldsV1.Raw))).To(Succeed())
		set.Leaves().Iterate(func(path fieldpath.Path) {
			fields = append(fields, path.String())
		})
	}

	return fields
}

// resolvedField returns the path of resolved of the impact of the entry type in an Incident.
func resolvedField(entryType v1alpha1.IncidentType, impact v1alpha1.Impact) string {
	return fieldpath.MakePathOrDie("spec", "incidents", fieldpath.KeyByFields("type", string(entryType)), "impact",
		fieldpath.KeyByFields("agent", impact.Agent, "entity", impact.Entity, "reason", impact.Reason),
		"resolved").String()
}

// newClock returns a fake clock at the start time of the condition specs.
func newClock() *testingclock.FakePassiveClock {
	return testingclock.NewFakePassiveClock(start)
}

// clockAt returns a fake clock at the given age of the Incident named name.
func clockAt(ctx context.Context, name string, age time.Duration) *testingclock.FakePassiveClock {
	GinkgoHelper()

	return testingclock.NewFakePassiveClock(getIncident(ctx, name).CreationTimestamp.Add(age))
}

// newReconciler returns the reconciler as the controller-manager wires it, with the client c and the clock clk.
func newReconciler(c client.Client, clk *testingclock.FakePassiveClock) *Reconciler {
	return NewReconciler(c, env.Client, testTTL, clk, controllerAgent)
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

// requestQueue is the work queue of the controller.
type requestQueue = workqueue.TypedRateLimitingInterface[reconcile.Request]

// requestOf returns the reconcile request of the Incident named name.
func requestOf(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: name}}
}

// pass runs one pass of r for the Incident named name, after the cache of the suite has the objects of the API server.
func pass(ctx context.Context, r *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	synced(ctx, informers, name)

	result, err := r.Reconcile(ctx, requestOf(name))
	Expect(err).NotTo(HaveOccurred())

	return result
}

// settle runs the passes of r until a pass writes nothing or the Incident is gone, and returns the last result.
func settle(ctx context.Context, r *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	for range 10 {
		before := objectVersions(ctx, name)
		result := pass(ctx, r, name)

		if gone(ctx, name) || objectVersions(ctx, name) == before {
			return result
		}
	}

	Fail("the passes of the Incident " + name + " write each time")

	return reconcile.Result{}
}

// objectVersions returns the versions of the Incident and of the Node named name in the API server.
func objectVersions(ctx context.Context, name string) string {
	GinkgoHelper()

	return versionOf(ctx, Default, env.Client, name, &v1alpha1.Incident{}) + " " +
		versionOf(ctx, Default, env.Client, name, &corev1.Node{})
}

// removal runs the pass of r that removes the conditions of the Incident named name, and asks for a later pass.
func removal(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: removalCheckDelay}),
		"no change of the cache shows the change of the field managers of the Node")
}

// applied runs the two passes of a new Incident: the first adds the finalizer, and the second applies the conditions.
func applied(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	pass(ctx, r, name)
	Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))
	pass(ctx, r, name)
}

// writes counts the applies of a client: to the status and the label of the Nodes, and to the Incidents.
type writes struct {
	// nodes counts the applies to the status of the Nodes.
	nodes atomic.Int32
	// states counts the applies of the state label to the Nodes.
	states atomic.Int32
	// finalizers counts the applies of the finalizer to the Incidents.
	finalizers atomic.Int32
	// resolves counts the applies of resolved to the Incidents.
	resolves atomic.Int32
	// copies counts the applies of the copies to the Incidents.
	copies atomic.Int32
}

// countWrites returns a client that writes with c, and counts its writes in w.
func countWrites(c client.WithWatch, w *writes) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration,
			opts ...client.ApplyOption) error {
			switch (&client.ApplyOptions{}).ApplyOptions(opts).FieldManager {
			case Name:
				w.resolves.Add(1)
			case escalationManager:
				w.copies.Add(1)
			case stateManager:
				w.states.Add(1)
			default:
				w.finalizers.Add(1)
			}

			return c.Apply(ctx, obj, opts...)
		},
		SubResourceApply: func(ctx context.Context, c client.Client, subResource string, obj runtime.ApplyConfiguration,
			opts ...client.SubResourceApplyOption) error {
			w.nodes.Add(1)

			return c.SubResource(subResource).Apply(ctx, obj, opts...)
		},
	})
}

// frozenCache returns a stopped cache, which still serves the Incident and the Node named name as they are now.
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

// splitReader reads the Incidents with incidents, and the Nodes with nodes.
type splitReader struct {
	// incidents reads the Incidents.
	incidents client.Reader
	// nodes reads the Nodes.
	nodes client.Reader
}

// Get reads a Node with nodes, and any other object with incidents.
func (r splitReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Node); ok {
		return r.nodes.Get(ctx, key, obj, opts...)
	}

	return r.incidents.Get(ctx, key, obj, opts...)
}

// List lists the objects with incidents.
func (r splitReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return r.incidents.List(ctx, list, opts...)
}

// chartRules are the rules of the ClusterRole of the controller in the chart, which needs no other rule.
var chartRules = []rbacv1.PolicyRule{
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidents"},
		Verbs: []string{"get", "list", "watch", "patch", "delete"}},
	{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list", "watch", "patch"}},
	{APIGroups: []string{""}, Resources: []string{"nodes/status"}, Verbs: []string{"patch"}},
	{APIGroups: []string{"authentication.k8s.io"}, Resources: []string{"selfsubjectreviews"}, Verbs: []string{"create"}},
}

// configWithChartRules returns a config of a user with only chartRules, after the authorizer allows the rules.
func configWithChartRules(ctx context.Context) *rest.Config {
	GinkgoHelper()

	user := uniqueName("incident-controller")
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: user}, Rules: chartRules}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: user},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}

	for _, obj := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
		})
	}

	Eventually(func(g Gomega) {
		for _, attributes := range []*authorizationv1.ResourceAttributes{
			{Verb: "delete", Group: v1alpha1.GroupVersion.Group, Resource: "incidents"},
			{Verb: "patch", Resource: "nodes"},
			{Verb: "patch", Resource: "nodes", Subresource: "status"},
		} {
			review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user, ResourceAttributes: attributes}}
			g.Expect(env.Client.Create(ctx, review)).To(Succeed())
			g.Expect(review.Status.Allowed).To(BeTrue())
		}
	}).Should(Succeed())

	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}

	return cfg
}

// startManager runs the controller with the clients of cfg in a manager, as the controller-manager does, counted in w.
func startManager(ctx context.Context, cfg *rest.Config, w *writes) {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = cacheOptions()

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	c, err := client.NewWithWatch(cfg, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper(),
		Cache: &client.CacheOptions{Reader: mgr.GetCache()}})
	Expect(err).NotTo(HaveOccurred())

	live, err := client.New(cfg, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper()})
	Expect(err).NotTo(HaveOccurred())
	Expect(NewReconciler(countWrites(c, w), live, testTTL, clock.RealClock{}, controllerAgent).SetupWithManager(mgr)).
		To(Succeed())

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})
}
