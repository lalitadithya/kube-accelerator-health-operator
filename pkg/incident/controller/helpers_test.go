package controller

import (
	"bytes"
	"context"
	"errors"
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
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The agents of the impacts of the specs: the service accounts of their tokens, as namespace/name.
const (
	// gpuMonitor is the agent of the impacts of the GPUs.
	gpuMonitor = "monitors/gpu-monitor"
	// nodeMonitor is the agent of the impacts of the node.
	nodeMonitor = "monitors/node-monitor"
	// controllerAgent is the agent of the copies: the service account of the controller.
	controllerAgent = "kube-accelerator-health-operator/incident-controller"
)

// The reasons of the impacts of the specs.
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

// The recovery actions of the impacts of the specs.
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
	// dcgmDiag is a diagnostic test of the GPUs.
	dcgmDiag = "dcgm-diag"
	// ncclTest is a test of the links between the GPUs, which a later report of an impact asks for.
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
var start = time.Now().
	UTC().
	Truncate(time.Second)

// at matches a time of a condition at instant, in any time zone: the API server returns local times.
func at(instant time.Time) gomegatypes.GomegaMatcher {
	return HaveField("Time", BeTemporally("==", instant))
}

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// nodeImpact is an open impact of the node with the reason and a reboot, from an entry with no tests.
func nodeImpact(reason string) incidentv1alpha1.Impact {
	return incidentv1alpha1.Impact{
		Reason:         reason,
		Agent:          nodeMonitor,
		RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: reboot}},
	}
}

// gpuImpact is an open impact of the GPU gpu with the reason and a reset of the GPU, from an entry with no tests.
func gpuImpact(gpu, reason string) incidentv1alpha1.Impact {
	return incidentv1alpha1.Impact{
		Entity:         incidentv1alpha1.EntityOf(incidentv1alpha1.EntitySelector{Kind: "gpu", Match: gpu}),
		Reason:         reason,
		Agent:          gpuMonitor,
		RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: reset}},
	}
}

// widerLadder is an open impact of the GPU gpu with the reason, with node steps after the reset in its ladder.
func widerLadder(gpu, reason string) incidentv1alpha1.Impact {
	impact := gpuImpact(gpu, reason)
	impact.RecoveryLadder = append(
		impact.RecoveryLadder,
		incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeNode, Action: reboot},
		incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeDevice, Action: fieldDiag},
		incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeNode, Action: contactSupport},
	)

	return impact
}

// copyOf returns the copy of a widerLadder impact as the controller writes it: its agent, and no device step.
func copyOf(impact incidentv1alpha1.Impact) incidentv1alpha1.Impact {
	impact.Agent = controllerAgent
	impact.RecoveryLadder = []incidentv1alpha1.RecoveryStep{
		{Scope: incidentv1alpha1.ScopeNode, Action: reboot},
		{Scope: incidentv1alpha1.ScopeNode, Action: contactSupport},
	}

	return impact
}

// escalation returns the Escalation request of impact in the entry of the type, as the remediation stage writes it.
func escalation(entryType incidentv1alpha1.IncidentType, impact incidentv1alpha1.Impact) incidentv1alpha1.StageRequest {
	return incidentv1alpha1.StageRequest{
		Type:         incidentv1alpha1.StageRequestEscalation,
		IncidentType: entryType,
		Agent:        impact.Agent,
		Entity:       impact.Entity,
		Reason:       impact.Reason,
		ReopenCount:  impact.ReopenCount,
	}
}

// withTests returns impact as the API server records it for an entry with validation tests.
func withTests(impact incidentv1alpha1.Impact) incidentv1alpha1.Impact {
	impact.ValidationTests = []string{dcgmDiag}

	return impact
}

// resolvedImpact returns impact after its end.
func resolvedImpact(impact incidentv1alpha1.Impact) incidentv1alpha1.Impact {
	impact.Resolved = true

	return impact
}

// resolved returns entry with each impact resolved, as the incident service records the end of each impact.
func resolved(entry incidentv1alpha1.IncidentEntry) incidentv1alpha1.IncidentEntry {
	entry.Impact = slices.Clone(entry.Impact)
	for i := range entry.Impact {
		entry.Impact[i] = resolvedImpact(entry.Impact[i])
	}

	return entry
}

// nodeEntry is an entry of the given type of the node nodeName with the impacts, as the API server records it.
func nodeEntry(
	entryType incidentv1alpha1.IncidentType,
	nodeName string,
	impacts ...incidentv1alpha1.Impact,
) incidentv1alpha1.IncidentEntry {
	return incidentv1alpha1.IncidentEntry{
		Type:     entryType,
		Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName},
		Impact:   impacts,
	}
}

// deviceEntry is an entry of the given device type with the impacts, as the API server records it.
func deviceEntry(
	entryType incidentv1alpha1.IncidentType,
	impacts ...incidentv1alpha1.Impact,
) incidentv1alpha1.IncidentEntry {
	return incidentv1alpha1.IncidentEntry{Type: entryType, Impact: impacts}
}

// openNodeEntry is an open entry of the node nodeName: the GPU fell off the bus, and the recovery is a reboot.
func openNodeEntry(nodeName string) incidentv1alpha1.IncidentEntry {
	return nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, nodeName, nodeImpact(fellOffBus))
}

// validatedEntry is an open entry of the type with one impact from an entry with validation tests.
func validatedEntry(entryType incidentv1alpha1.IncidentType, nodeName string) incidentv1alpha1.IncidentEntry {
	deviceType := entryType == incidentv1alpha1.IncidentTypeDeviceFailed ||
		entryType == incidentv1alpha1.IncidentTypeDeviceDegraded

	if deviceType {
		return deviceEntry(entryType, withTests(gpuImpact("GPU-0", xidError)))
	}

	return nodeEntry(entryType, nodeName, withTests(nodeImpact(kernelPanic)))
}

// createNode creates the Node named name with the condition Ready of its kubelet, and deletes it after the spec.
func createNode(ctx context.Context, name string) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		key := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, key))).To(Succeed())
	})

	node.Status.Conditions = []corev1.NodeCondition{
		{
			Type:               corev1.NodeReady,
			Status:             corev1.ConditionTrue,
			Reason:             "KubeletReady",
			Message:            "kubelet is posting ready status",
			LastHeartbeatTime:  metav1.NewTime(start),
			LastTransitionTime: metav1.NewTime(start),
		},
	}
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
func conditionOf(ctx context.Context, name string, conditionType incidentv1alpha1.IncidentType) *corev1.NodeCondition {
	GinkgoHelper()

	return findCondition(getNode(ctx, name).Status.Conditions, corev1.NodeConditionType(conditionType))
}

// typesOf returns the types of the conditions of the Node named name, from the API server.
func typesOf(ctx context.Context, name string) []corev1.NodeConditionType {
	GinkgoHelper()

	var nodeConditionTypes []corev1.NodeConditionType
	for _, condition := range getNode(ctx, name).Status.Conditions {
		nodeConditionTypes = append(nodeConditionTypes, condition.Type)
	}

	return nodeConditionTypes
}

// createIncident creates the Incident of the Node named name with nodeUID and entries, and deletes it after the spec.
func createIncident(
	ctx context.Context,
	name string,
	nodeUID types.UID,
	entries ...incidentv1alpha1.IncidentEntry,
) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.IncidentSpec{
			Incidents: entries,
			NodeMeta:  &incidentv1alpha1.NodeMeta{Name: name, UID: nodeUID},
		},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		key := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		noFinalizers := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))

		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, key, noFinalizers))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, key))).To(Succeed())
	})

	return incident
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// gone reports whether the API server has no Incident named name.
func gone(ctx context.Context, name string) bool {
	GinkgoHelper()

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, &incidentv1alpha1.Incident{})
	if apierrors.IsNotFound(err) {
		return true
	}

	Expect(err).NotTo(HaveOccurred())

	return false
}

// setEntries replaces the entries of the Incident named name, as the incident service does.
func setEntries(ctx context.Context, name string, entries ...incidentv1alpha1.IncidentEntry) {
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

	Expect(env.Client.Delete(ctx, &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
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

	section := &incidentv1alpha1.QuarantineStatus{
		Plan: &incidentv1alpha1.QuarantinePlan{
			Operation: incidentv1alpha1.QuarantineOperationQuarantine,
			Cordon:    &incidentv1alpha1.Cordon{},
		},
	}
	if reason == incidentv1alpha1.ReasonUnquarantined {
		section.Plan.Operation = incidentv1alpha1.QuarantineOperationUnquarantine
	}

	incident := getIncident(ctx, name)
	condition := incidentv1alpha1.StageCondition(
		incident,
		incidentv1alpha1.ConditionQuarantined,
		status,
		reason,
		"set by the spec",
	)

	incidentStatus := &incidentv1alpha1.IncidentStatus{Quarantine: section}

	_, err := stage.Record(ctx, env.Client, incident, "quarantine", incidentStatus, condition)
	Expect(err).NotTo(HaveOccurred())
}

// stageManagers are the field managers of the stage conditions: the stages that write them.
var stageManagers = map[string]string{
	incidentv1alpha1.ConditionQuarantined:  "quarantine",
	incidentv1alpha1.ConditionDrained:      "drainer",
	incidentv1alpha1.ConditionLogCollected: "logcollector",
	incidentv1alpha1.ConditionRemediated:   remediationStage,
}

// recordStage records conditionType with the reason at generation in the Incident named name, as its stage does.
func recordStage(ctx context.Context, name, conditionType, reason string, generation int64) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == incidentv1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)
	condition := incidentv1alpha1.StageCondition(incident, conditionType, status, reason, "set by the spec")
	condition.ObservedGeneration = generation

	owner := stageManagers[conditionType]

	_, err := stage.Record(ctx, env.Client, incident, owner, &incidentv1alpha1.IncidentStatus{}, condition)
	Expect(err).NotTo(HaveOccurred())
}

// stateOf returns the value of the state label of the Node named name, from the API server, or "" with no label.
func stateOf(ctx context.Context, name string) incidentv1alpha1.NodeState {
	GinkgoHelper()

	return incidentv1alpha1.NodeState(getNode(ctx, name).Labels[incidentv1alpha1.NodeStateLabel])
}

// recordAt records the condition conditionType of the stage owner in the Incident named name, at transitionTime.
func recordAt(ctx context.Context, name, owner, conditionType string, transitionTime time.Time) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	condition := incidentv1alpha1.StageCondition(
		incident,
		conditionType,
		metav1.ConditionTrue,
		incidentv1alpha1.ReasonInProgress,
		"set by the spec",
	)
	condition.LastTransitionTime = metav1.NewTime(transitionTime)

	_, err := stage.Record(ctx, env.Client, incident, owner, &incidentv1alpha1.IncidentStatus{}, condition)
	Expect(err).NotTo(HaveOccurred())
}

// recordRemediated records Remediated with the reason at the generation of the Incident named name, as the stage does.
func recordRemediated(ctx context.Context, name, reason string) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == incidentv1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)
	condition := incidentv1alpha1.StageCondition(
		incident,
		incidentv1alpha1.ConditionRemediated,
		status,
		reason,
		"set by the spec",
	)

	_, err := stage.Record(ctx, env.Client, incident, remediationStage, &incidentv1alpha1.IncidentStatus{}, condition)
	Expect(err).NotTo(HaveOccurred())
}

// recordRequests records the requests and Remediated with the reason in the Incident named name, as the stage does.
func recordRequests(ctx context.Context, name, reason string, requests ...incidentv1alpha1.StageRequest) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == incidentv1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)
	section := &incidentv1alpha1.RemediationStatus{
		ObservedGeneration: incident.Generation,
		Requests:           requests,
	}
	condition := incidentv1alpha1.StageCondition(
		incident,
		incidentv1alpha1.ConditionRemediated,
		status,
		reason,
		"set by the spec",
	)

	incidentStatus := &incidentv1alpha1.IncidentStatus{Remediation: section}

	_, err := stage.Record(ctx, env.Client, incident, remediationStage, incidentStatus, condition)
	Expect(err).NotTo(HaveOccurred())
}

// report applies the entries to the Incident named name as their agent with force, as the API server applies a call.
func report(ctx context.Context, name string, entries ...incidentv1alpha1.IncidentEntry) error {
	incident := &incidentv1alpha1.Incident{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
		return fmt.Errorf("failed to read the Incident %s: %w", name, err)
	}

	spec := &incidentv1alpha1.IncidentSpec{Incidents: entries}
	agent := entries[0].Impact[0].Agent

	if _, err := kubeclient.ApplySpec(ctx, env.Client, incident, spec, agent, false); err != nil {
		return fmt.Errorf("failed to apply the entries to the Incident %s: %w", name, err)
	}

	return nil
}

// impactOf returns the impact of the entry type with the key of impact in the Incident named name.
func impactOf(
	ctx context.Context,
	name string,
	entryType incidentv1alpha1.IncidentType,
	impact incidentv1alpha1.Impact,
) incidentv1alpha1.Impact {
	GinkgoHelper()

	for _, entry := range getIncident(ctx, name).Spec.Incidents {
		if entry.Type != entryType {
			continue
		}

		for _, stored := range entry.Impact {
			sameKey := stored.Entity == impact.Entity && stored.Reason == impact.Reason && stored.Agent == impact.Agent
			if sameKey {
				return stored
			}
		}
	}

	Fail(fmt.Sprintf(
		"the Incident %s has no impact %q %q %q in the entry %s",
		name,
		impact.Entity,
		impact.Reason,
		impact.Agent,
		entryType,
	))

	return incidentv1alpha1.Impact{}
}

// ownedFields returns the leaf fields of incident that the resolves of the controller own, as paths.
func ownedFields(incident *incidentv1alpha1.Incident) []string {
	GinkgoHelper()

	var fields []string

	for _, managed := range incident.ManagedFields {
		if managed.Manager != Name {
			continue
		}

		Expect(managed.Operation).To(Equal(metav1.ManagedFieldsOperationApply))
		Expect(managed.Subresource).To(BeEmpty())

		ownedSet := &fieldpath.Set{}
		Expect(ownedSet.FromJSON(bytes.NewReader(managed.FieldsV1.Raw))).To(Succeed())
		ownedSet.Leaves().Iterate(func(path fieldpath.Path) {
			fields = append(fields, path.String())
		})
	}

	return fields
}

// resolvedField returns the path of resolved of the impact of the entry type in an Incident.
func resolvedField(entryType incidentv1alpha1.IncidentType, impact incidentv1alpha1.Impact) string {
	entryKey := fieldpath.KeyByFields("type", string(entryType))
	impactKey := fieldpath.KeyByFields("agent", impact.Agent, "entity", impact.Entity, "reason", impact.Reason)
	path := fieldpath.MakePathOrDie("spec", "incidents", entryKey, "impact", impactKey, "resolved")

	return path.String()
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

// newReconciler returns the reconciler with both Node writes, as the e2e values wire it, with the client and clock.
func newReconciler(kubeClient client.Client, fakeClock *testingclock.FakePassiveClock) *Reconciler {
	nodeConditions, nodeStateLabel := true, true

	return NewReconciler(kubeClient, env.Client, testTTL, fakeClock, controllerAgent, nodeConditions, nodeStateLabel)
}

// synced waits until reader has the Incident and the Node named name as the API server has them.
func synced(ctx context.Context, reader client.Reader, name string) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		g.Expect(versionOf(ctx, g, reader, name, &incidentv1alpha1.Incident{})).
			To(Equal(versionOf(ctx, g, env.Client, name, &incidentv1alpha1.Incident{})))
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

// requestOf returns the reconcile request of the Incident named name.
func requestOf(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: name}}
}

// pass runs one pass of reconciler for the Incident named name, after the cache of the suite has the API objects.
func pass(ctx context.Context, reconciler *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	synced(ctx, informers, name)

	result, err := reconciler.Reconcile(ctx, requestOf(name))
	Expect(err).NotTo(HaveOccurred())

	return result
}

// settle runs passes of reconciler until a pass writes nothing or the Incident is gone, and returns the last result.
func settle(ctx context.Context, reconciler *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	for range 10 {
		before := objectVersions(ctx, name)
		result := pass(ctx, reconciler, name)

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

	return versionOf(ctx, Default, env.Client, name, &incidentv1alpha1.Incident{}) + " " +
		versionOf(ctx, Default, env.Client, name, &corev1.Node{})
}

// removal runs the pass of reconciler that removes the conditions of the Incident named name, and expects a requeue.
func removal(ctx context.Context, reconciler *Reconciler, name string) {
	GinkgoHelper()

	Expect(pass(ctx, reconciler, name)).To(
		Equal(reconcile.Result{RequeueAfter: removalCheckDelay}),
		"no change of the cache shows the change of the field managers of the Node",
	)
}

// applied runs the two passes of a new Incident: the first adds the finalizer, and the second applies the conditions.
func applied(ctx context.Context, reconciler *Reconciler, name string) {
	GinkgoHelper()

	pass(ctx, reconciler, name)
	Expect(getIncident(ctx, name).Finalizers).To(ContainElement(incidentv1alpha1.NodeConditionsFinalizer))
	pass(ctx, reconciler, name)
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

// countWrites returns a client that writes with writer, and counts its writes in counts.
func countWrites(writer client.WithWatch, counts *writes) client.WithWatch {
	return interceptor.NewClient(writer, interceptor.Funcs{
		Apply: func(
			ctx context.Context,
			wrapped client.WithWatch,
			obj runtime.ApplyConfiguration,
			opts ...client.ApplyOption,
		) error {
			fieldManager := (&client.ApplyOptions{}).ApplyOptions(opts).FieldManager

			switch fieldManager {
			case Name:
				counts.resolves.Add(1)
			case escalationManager:
				counts.copies.Add(1)
			case stateManager:
				counts.states.Add(1)
			default:
				counts.finalizers.Add(1)
			}

			return wrapped.Apply(ctx, obj, opts...)
		},
		SubResourceApply: func(
			ctx context.Context,
			wrapped client.Client,
			subResource string,
			obj runtime.ApplyConfiguration,
			opts ...client.SubResourceApplyOption,
		) error {
			counts.nodes.Add(1)

			return wrapped.SubResource(subResource).Apply(ctx, obj, opts...)
		},
	})
}

// frozenCache returns a stopped cache, which still serves the Incident and the Node named name as they are now.
func frozenCache(ctx context.Context, name string) ctrlcache.Cache {
	GinkgoHelper()

	frozen, err := ctrlcache.New(env.Config, cacheOptions())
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

	readerClient, err := client.NewWithWatch(env.Config, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: reader},
	})
	Expect(err).NotTo(HaveOccurred())

	return readerClient
}

// errNodeRead is the error of a read of a Node from the API server in a spec that allows no such read.
var errNodeRead = errors.New("the pass read a Node from the API server")

// noNodeReads returns a reader of the API server that refuses each read of a Node with errNodeRead.
func noNodeReads() client.Reader {
	return interceptor.NewClient(env.Client, interceptor.Funcs{
		Get: func(
			ctx context.Context,
			wrapped client.WithWatch,
			key client.ObjectKey,
			obj client.Object,
			opts ...client.GetOption,
		) error {
			gvk, err := apiutil.GVKForObject(obj, env.Scheme)
			if err != nil {
				return fmt.Errorf("failed to find the kind of the object: %w", err)
			}

			if gvk.Kind == "Node" {
				return errNodeRead
			}

			return wrapped.Get(ctx, key, obj, opts...)
		},
	})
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

// chartRules are the rules of the ClusterRole of the controller in the chart with the defaults: no Node write.
var chartRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"incidents"},
		Verbs:     []string{"get", "list", "watch", "patch", "delete"},
	},
	{
		APIGroups: []string{"authentication.k8s.io"},
		Resources: []string{"selfsubjectreviews"},
		Verbs:     []string{"create"},
	},
}

// nodeWriteRules are the rules that the chart adds to chartRules when the values turn on both Node writes.
var nodeWriteRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{""},
		Resources: []string{"nodes"},
		Verbs:     []string{"get", "list", "watch", "patch"},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"nodes/status"},
		Verbs:     []string{"patch"},
	},
}

// configWithChartRules returns a config of a user with only the chart rules, and nodeWriteRules with nodeWrites.
func configWithChartRules(ctx context.Context, nodeWrites bool) *rest.Config {
	GinkgoHelper()

	rules := slices.Clone(chartRules)
	checkedAttributes := []*authorizationv1.ResourceAttributes{
		{
			Verb:     "delete",
			Group:    incidentv1alpha1.GroupVersion.Group,
			Resource: "incidents",
		},
	}

	if nodeWrites {
		rules = append(rules, nodeWriteRules...)
		checkedAttributes = append(
			checkedAttributes,
			&authorizationv1.ResourceAttributes{Verb: "patch", Resource: "nodes"},
			&authorizationv1.ResourceAttributes{
				Verb:        "patch",
				Resource:    "nodes",
				Subresource: "status",
			},
		)
	}

	user := uniqueName("incident-controller")
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: user}, Rules: rules}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     user,
		},
		Subjects: []rbacv1.Subject{
			{
				APIGroup: rbacv1.GroupName,
				Kind:     rbacv1.UserKind,
				Name:     user,
			},
		},
	}

	for _, obj := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
		})
	}

	Eventually(func(g Gomega) {
		for _, attributes := range checkedAttributes {
			review := &authorizationv1.SubjectAccessReview{
				Spec: authorizationv1.SubjectAccessReviewSpec{
					User:               user,
					ResourceAttributes: attributes,
				},
			}
			g.Expect(env.Client.Create(ctx, review)).To(Succeed())
			g.Expect(review.Status.Allowed).To(BeTrue())
		}
	}).Should(Succeed())

	config := rest.CopyConfig(env.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user}

	return config
}

// startManager runs the controller in a manager with the clients of config and both Node writes with nodeWrites.
func startManager(ctx context.Context, config *rest.Config, counts *writes, nodeWrites bool) {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = cacheOptions()

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	cachedClient, err := client.NewWithWatch(config, client.Options{
		Scheme: env.Scheme,
		Mapper: mgr.GetRESTMapper(),
		Cache:  &client.CacheOptions{Reader: mgr.GetCache()},
	})
	Expect(err).NotTo(HaveOccurred())

	live, err := client.New(config, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper()})
	Expect(err).NotTo(HaveOccurred())

	reconciler := NewReconciler(
		countWrites(cachedClient, counts),
		live,
		testTTL,
		clock.RealClock{},
		controllerAgent,
		nodeWrites,
		nodeWrites,
	)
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
		Eventually(done).Should(BeClosed())
	})
}
