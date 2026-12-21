package kubeclient

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// The field managers of the specs of ApplySpec, and the reason of their impact.
const (
	// serviceManager creates the Incidents of the specs, as the incident service does.
	serviceManager = "incident-service"
	// agentManager applies the impacts of an agent: the username of the service account of the agent.
	agentManager = "system:serviceaccount:monitors:gpu-monitor"
	// xidReason is the reason of the impact of the specs, with the agent that reports it.
	xidReason = agentManager + "/GpuXidError"
)

// gpuFailure returns the spec of a failure of the GPU GPU-0 whose recovery is action, as the agent reports it.
func gpuFailure(action string, resolved bool) *v1alpha1.IncidentSpec {
	return &v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed,
		Impact: []v1alpha1.Impact{{Entity: "gpu/GPU-0", Reason: xidReason, Resolved: resolved,
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: action}}}}}}}
}

// createIncident creates an Incident with an open failure of a GPU as serviceManager, and deletes it after the spec.
func createIncident(ctx context.Context) *v1alpha1.Incident {
	GinkgoHelper()

	name := uniqueName("node")
	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: *gpuFailure("COMPONENT_RESET", false)}
	incident.Spec.NodeMeta = &v1alpha1.NodeMeta{Name: name, UID: "node-uid"}

	Expect(env.Client.Create(ctx, incident, client.FieldOwner(serviceManager))).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return incident
}

// storedIncident reads the Incident named name from the API server.
func storedIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// applyWithNoForce applies spec to the Incident named name as fieldOwner with server-side apply and no force.
func applyWithNoForce(ctx context.Context, name string, spec *v1alpha1.IncidentSpec, fieldOwner string) error {
	GinkgoHelper()

	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(spec)
	Expect(err).NotTo(HaveOccurred())

	apply := &unstructured.Unstructured{Object: map[string]any{"spec": content}}
	apply.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("Incident"))
	apply.SetName(name)

	return env.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(fieldOwner))
}

var _ = Describe("ApplySpec", func() {
	It("applies the spec with force as the field manager, also over the value of another manager, and returns the "+
		"reply", func(ctx SpecContext) {
		incident := createIncident(ctx)
		change := gpuFailure("RESTART_BM", true)

		err := applyWithNoForce(ctx, incident.Name, change, agentManager)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "with no force, want a conflict, got %v", err)

		reply, err := ApplySpec(ctx, env.Client, incident, change, agentManager, false)
		Expect(err).NotTo(HaveOccurred())

		stored := storedIncident(ctx, incident.Name)
		Expect(stored.Spec.Incidents).To(Equal(change.Incidents))
		Expect(stored.Spec.NodeMeta).To(Equal(incident.Spec.NodeMeta), "the apply keeps the fields of others")
		Expect(stored.ManagedFields).To(ContainElement(And(HaveField("Manager", agentManager),
			HaveField("Operation", metav1.ManagedFieldsOperationApply))))
		Expect(stored.Generation).To(BeNumerically(">", incident.Generation))
		Expect(reply.GetGeneration()).To(Equal(stored.Generation))
	})

	It("sends the resourceVersion of the object only with lock: with lock, a stale object is a conflict",
		func(ctx SpecContext) {
			incident := createIncident(ctx)
			stale := incident.DeepCopy()

			_, err := ApplySpec(ctx, env.Client, incident, gpuFailure("RESTART_BM", false), agentManager, true)
			Expect(err).NotTo(HaveOccurred(), "the object of the last read has the current resourceVersion")

			_, err = ApplySpec(ctx, env.Client, stale, gpuFailure("REBOOT", false), agentManager, true)
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "with lock, want a conflict, got %v", err)
			Expect(storedIncident(ctx, incident.Name).Spec.Incidents).To(
				Equal(gpuFailure("RESTART_BM", false).Incidents))

			_, err = ApplySpec(ctx, env.Client, stale, gpuFailure("REBOOT", false), agentManager, false)
			Expect(err).NotTo(HaveOccurred(), "with no lock, a stale object applies")
			Expect(storedIncident(ctx, incident.Name).Spec.Incidents).To(Equal(gpuFailure("REBOOT", false).Incidents))
		})

	It("puts only the trace annotation of the object in the apply", func(ctx SpecContext) {
		traceparent := "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
		incident := createIncident(ctx)
		incident.Annotations = map[string]string{"example.com/note": "not in the apply",
			tracing.Annotation: traceparent}

		_, err := ApplySpec(ctx, env.Client, incident, gpuFailure("RESTART_BM", false), agentManager, true)
		Expect(err).NotTo(HaveOccurred())
		Expect(storedIncident(ctx, incident.Name).Annotations).To(Equal(map[string]string{
			tracing.Annotation: traceparent}))

		untraced := createIncident(ctx)
		_, err = ApplySpec(ctx, env.Client, untraced, gpuFailure("RESTART_BM", false), agentManager, true)
		Expect(err).NotTo(HaveOccurred())
		Expect(storedIncident(ctx, untraced.Name).Annotations).To(BeEmpty())
	})
})
