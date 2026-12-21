package incidentcontroller

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The agents of the faults of the specs: the usernames of the service accounts of their tokens.
const (
	// gpuMonitor is the agent of the faults of the GPUs.
	gpuMonitor = "system:serviceaccount:monitors:gpu-monitor"
	// eccMonitor is the agent of the ECC faults of the GPUs.
	eccMonitor = "system:serviceaccount:monitors:ecc-monitor"
	// nodeMonitor is the agent of the faults of the node.
	nodeMonitor = "system:serviceaccount:monitors:node-monitor"
)

// The reasons of the faults of the specs, as agent/Reason.
const (
	// xidError is an XID error of a GPU.
	xidError = gpuMonitor + "/GpuXidError"
	// eccError is a double-bit ECC error of a GPU.
	eccError = eccMonitor + "/GpuDoubleBitEccError"
	// kernelPanic is a kernel panic of the node.
	kernelPanic = nodeMonitor + "/KernelPanic"
	// thermal is a node at its thermal limit.
	thermal = nodeMonitor + "/ThermalLimitReached"
	// pcieDown is a PCIe link of the node that is down.
	pcieDown = nodeMonitor + "/PcieLinkDown"
)

// The recovery actions of the faults of the specs.
const (
	// reset is the reset of a GPU.
	reset = "COMPONENT_RESET"
	// reboot is the reboot of the node.
	reboot = "REBOOT"
	// restart is the restart of the bare-metal node.
	restart = "RESTART_BM"
)

// remediationStage is the field manager of the condition Remediated: the remediation stage.
const remediationStage = "remediation"

// nodeUID is the UID in the nodeMeta of the Incidents. The controller does not read the Nodes.
const nodeUID types.UID = "uid-of-the-node"

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// gpuImpact is an open fault of the GPU gpu with the reason and a reset of the GPU, from an incident with no tests.
func gpuImpact(gpu, reason string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Entity:         v1alpha1.EntityOf(v1alpha1.EntitySelector{Kind: "gpu", Match: gpu}),
		Reason:         reason,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset}},
	}
}

// nodeImpact is an open fault of the node with the reason and a reboot, from an incident with no tests.
func nodeImpact(reason string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Reason:         reason,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot}},
	}
}

// withTests returns impact as the API server records it for an incident with validation tests.
func withTests(impact v1alpha1.Impact) v1alpha1.Impact {
	impact.AutoResolveOnValidation = true

	return impact
}

// resolvedImpact returns impact after the end of its fault.
func resolvedImpact(impact v1alpha1.Impact) v1alpha1.Impact {
	impact.Resolved = true

	return impact
}

// resolvedEntry returns entry with each impact resolved.
func resolvedEntry(entry v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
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

// validatedFailure is an open failure of the type with one fault from an incident with validation tests.
func validatedFailure(entryType v1alpha1.IncidentType, node string) v1alpha1.IncidentEntry {
	if entryType == v1alpha1.IncidentTypeDeviceFailed || entryType == v1alpha1.IncidentTypeDeviceDegraded {
		return deviceEntry(entryType, withTests(gpuImpact("GPU-0", xidError)))
	}

	return nodeEntry(entryType, node, withTests(nodeImpact(kernelPanic)))
}

// createIncident creates the Incident of the node named name with the entries, and deletes it after the spec.
func createIncident(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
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

// impactOf returns the impact of the entry type with the keys of impact in the Incident named name.
func impactOf(ctx context.Context, name string, entryType v1alpha1.IncidentType,
	impact v1alpha1.Impact) v1alpha1.Impact {
	GinkgoHelper()

	for _, entry := range getIncident(ctx, name).Spec.Incidents {
		if entry.Type != entryType {
			continue
		}

		for _, stored := range entry.Impact {
			if stored.Entity == impact.Entity && stored.Reason == impact.Reason {
				return stored
			}
		}
	}

	Fail(fmt.Sprintf("the Incident %s has no impact %q %q in the entry %s", name, impact.Entity, impact.Reason,
		entryType))

	return v1alpha1.Impact{}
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

// pause sets responsePaused of the Incident named name, as a user does to stop the response of the pipeline.
func pause(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Spec.ResponsePaused = true
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// markDeleted deletes the Incident named name while the finalizer of the node condition controller keeps it.
func markDeleted(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, v1alpha1.NodeConditionsFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
}

// report applies the entries to the Incident named name as their agent with force, as the API server applies a call.
func report(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) error {
	agent, _, ok := v1alpha1.SplitReason(entries[0].Impact[0].Reason)
	if !ok {
		return fmt.Errorf("the reason %q has no agent", entries[0].Impact[0].Reason)
	}

	incident := &v1alpha1.Incident{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
		return err
	}

	_, err := kubeclient.ApplySpec(ctx, env.Client, incident, &v1alpha1.IncidentSpec{Incidents: entries}, agent, false)

	return err
}

// ownedFields returns the leaf fields of incident that the applies of the controller own, as paths.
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
		fieldpath.KeyByFields("entity", impact.Entity, "reason", impact.Reason), "resolved").String()
}

// passes records the work of the controller through its client: the versions that its passes read, and its applies.
type passes struct {
	// read has the resourceVersion of the last read of each Incident, by name.
	read sync.Map
	// applies counts the applies of the controller.
	applies atomic.Int32
	// beforeApply runs before each apply of the controller when it is set, such as a write of an agent.
	beforeApply func(ctx context.Context)
	// mu guards failures.
	mu sync.Mutex
	// failures are the errors of the applies that failed, in order.
	failures []error
}

// failed returns the errors of the applies of the controller that failed, in order.
func (p *passes) failed() []error {
	p.mu.Lock()
	defer p.mu.Unlock()

	return slices.Clone(p.failures)
}

// lastRead returns the resourceVersion of the last read of the Incident named name by a pass, or "" with no read.
func (p *passes) lastRead(name string) string {
	version, ok := p.read.Load(name)
	if !ok {
		return ""
	}

	return version.(string)
}

// recorded returns a client that works with c, and records in p the reads of the Incidents and the applies.
func recorded(c client.WithWatch, p *passes) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
			opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}

			p.read.Store(key.Name, obj.GetResourceVersion())

			return nil
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration,
			opts ...client.ApplyOption) error {
			p.applies.Add(1)

			if p.beforeApply != nil {
				p.beforeApply(ctx)
			}

			err := c.Apply(ctx, obj, opts...)
			if err != nil {
				p.mu.Lock()
				p.failures = append(p.failures, err)
				p.mu.Unlock()
			}

			return err
		},
	})
}

// startController runs the controller with cfg in a manager with the shared cache, and records its passes in p.
func startController(ctx context.Context, cfg *rest.Config, p *passes) {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = cacheOptions()

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	c, err := client.NewWithWatch(cfg, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper(),
		Cache: &client.CacheOptions{Reader: mgr.GetCache()}})
	Expect(err).NotTo(HaveOccurred())
	Expect(NewReconciler(recorded(c, p)).SetupWithManager(mgr)).To(Succeed())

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

// writesNothing checks that a pass reads the last version of the Incident named name, and that no other apply follows.
func writesNothing(ctx context.Context, p *passes, name string) {
	GinkgoHelper()

	version := getIncident(ctx, name).ResourceVersion
	Eventually(func() string { return p.lastRead(name) }).Should(Equal(version),
		"a pass reads the last version of the Incident")
	applies := p.applies.Load()
	Consistently(func(g Gomega) {
		incident := &v1alpha1.Incident{}
		g.Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())
		g.Expect(incident.ResourceVersion).To(Equal(version))
		g.Expect(p.applies.Load()).To(Equal(applies))
	}).Should(Succeed())
}

// failures returns a description of a failed check: the errors of the applies of the controller that failed.
func failures(p *passes) func() string {
	return func() string {
		return fmt.Sprintf("the failed applies of the controller: %v", p.failed())
	}
}

// chartRules are the rules of the ClusterRole of the controller in the chart, which needs no other rule.
var chartRules = []rbacv1.PolicyRule{
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidents"},
		Verbs: []string{"get", "list", "watch", "patch"}},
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
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User: user, ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb: "patch", Group: v1alpha1.GroupVersion.Group, Resource: "incidents",
			},
		}}
		g.Expect(env.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue())
	}).Should(Succeed())

	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}

	return cfg
}
