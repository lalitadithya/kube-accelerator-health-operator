package incidentservice

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// The agents of the calls of the specs: the usernames of the service accounts of two health checks.
const (
	// reporter is the agent of most calls.
	reporter = "system:serviceaccount:monitors:health-check"
	// otherAgent is a second agent, which reports for the same nodes.
	otherAgent = "system:serviceaccount:monitors:other-check"
)

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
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

// cleanupIncident deletes the Incident named name after the spec.
func cleanupIncident(name string) {
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{
			Name: name}}))).To(Succeed())
	})
}

// nodeImpact returns the impact of the node named node: the scope NODE, and the component kind node.
func nodeImpact(node string) *incidentv1.Impact {
	return &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: incidentv1.ComponentKindNode,
		Identifier: &incidentv1.Impact_Name{Name: node}}
}

// failure is a critical failure of the node named node, as a health check reports it, with the reason.
func failure(node, reason string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Reason: reason,
		Impact: []*incidentv1.Impact{nodeImpact(node)},
		Status: incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
		},
	}
}

// resolved returns the incident as the end of its fault: the status RESOLVED, and no ladder.
func resolved(incident *incidentv1.Incident) *incidentv1.Incident {
	incident.Status = incidentv1.IncidentStatus_RESOLVED
	incident.RemediationLadder = nil

	return incident
}

// recovery is the end of the failure of failure.
func recovery(node, reason string) *incidentv1.Incident {
	return resolved(failure(node, reason))
}

// newService returns an IncidentService with the client of the suite, the history, and no policies: no rule skips.
func newService(history bool) *IncidentService {
	return serviceOf(env.Client, env.Client, history, nil)
}

// serviceOf returns an IncidentService of the clients, the history and the policies, and fails the spec on an error.
func serviceOf(c client.Client, nodes client.Reader, history bool,
	policies *pipelinepolicy.Policies) *IncidentService {
	GinkgoHelper()

	s, err := NewIncidentService(c, nodes, history, policies)
	Expect(err).NotTo(HaveOccurred())

	return s
}

// callerContext returns ctx with the caller that the authorization gives to a call of the agent for the node.
func callerContext(ctx context.Context, agent, node string) context.Context {
	return grpcauth.ContextWithCaller(ctx, &grpcauth.Caller{Identity: grpcauth.Identity{Username: agent}, Node: node})
}

// reportAs sends the incidents to s in one call of the agent for the node.
func reportAs(ctx context.Context, s *IncidentService, agent, node string, incidents ...*incidentv1.Incident) error {
	_, err := s.Report(callerContext(ctx, agent, node), &incidentv1.Incidents{Version: 1, Incidents: incidents})

	return err
}

// report sends the incidents to s in one call of the reporter for the node.
func report(ctx context.Context, s *IncidentService, node string, incidents ...*incidentv1.Incident) error {
	return reportAs(ctx, s, reporter, node, incidents...)
}

// reportRetried sends the call of the agent again while it gets Unavailable, as a caller does after a lost race.
func reportRetried(ctx context.Context, s *IncidentService, agent, node string,
	incidents ...*incidentv1.Incident) error {
	return retry.OnError(retry.DefaultBackoff, func(err error) bool { return status.Code(err) == codes.Unavailable },
		func() error { return reportAs(ctx, s, agent, node, incidents...) })
}

// reportAgain sends the incidents to s in one call twice: the reply of the second call waits for its reports.
func reportAgain(ctx context.Context, s *IncidentService, node string, incidents ...*incidentv1.Incident) error {
	if err := report(ctx, s, node, incidents...); err != nil {
		return err
	}

	return report(ctx, s, node, incidents...)
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// nodeReadCounter returns a client that counts its reads of the metadata of a Node.
func nodeReadCounter(reads *atomic.Int32) client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
		key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*metav1.PartialObjectMetadata); ok {
			reads.Add(1)
		}

		return c.Get(ctx, key, obj, opts...)
	}})
}

// beStatus succeeds for a gRPC error with the code, and with message in its message.
func beStatus(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

// beImpact succeeds for an impact of the reporter with the entity, the reason, the state, and the actions of a ladder.
func beImpact(entity, reason string, resolved bool, actions ...string) OmegaMatcher {
	ladder := make([]any, 0, len(actions))
	for _, action := range actions {
		ladder = append(ladder, HaveField("Action", action))
	}

	return And(HaveField("Entity", entity), HaveField("Reason", reporter+"/"+reason),
		HaveField("Resolved", resolved), HaveField("RecoveryLadder", HaveExactElements(ladder...)))
}

// appliedFields returns the fields of the Incident that the apply of the manager owns, in the JSON of managedFields.
func appliedFields(incident *v1alpha1.Incident, manager string) string {
	GinkgoHelper()

	var fields []string

	for _, entry := range incident.ManagedFields {
		if entry.Manager == manager && entry.Operation == metav1.ManagedFieldsOperationApply && entry.FieldsV1 != nil {
			fields = append(fields, string(entry.FieldsV1.Raw))
		}
	}

	Expect(fields).To(HaveLen(1), "the applies of %s", manager)

	return fields[0]
}

var _ = Describe("The writes of the incident service", func() {
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_NewFault_CreatesObjectOwnedByNode
	It("creates the empty Incident for the first open incident: the nodeMeta of the Node, the four entries, and the "+
		"field managers of the service and of the impacts", func(ctx SpecContext) {
		name := uniqueName("node")
		node := createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).To(Succeed())

		incident := getIncident(ctx, name)
		selector := &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: name}
		Expect(incident.Spec.NodeMeta).To(Equal(&v1alpha1.NodeMeta{Name: name, UID: node.UID}))
		Expect(incident.Spec.Incidents).To(HaveExactElements(
			And(HaveField("Type", v1alpha1.IncidentTypeDeviceFailed), HaveField("Selector", BeNil()),
				HaveField("Impact", BeEmpty())),
			And(HaveField("Type", v1alpha1.IncidentTypeDeviceDegraded), HaveField("Selector", BeNil()),
				HaveField("Impact", BeEmpty())),
			And(HaveField("Type", v1alpha1.IncidentTypeNodeFailed), HaveField("Selector", Equal(selector)),
				HaveField("Impact", HaveExactElements(beImpact("", "DeviceFellOffBus", false, "REBOOT")))),
			And(HaveField("Type", v1alpha1.IncidentTypeNodeDegraded), HaveField("Selector", Equal(selector)),
				HaveField("Impact", BeEmpty()))))
		Expect(incident.ManagedFields).To(ConsistOf(
			And(HaveField("Manager", FieldManager), HaveField("Operation", metav1.ManagedFieldsOperationUpdate)),
			And(HaveField("Manager", (&IncidentService{}).fieldManager(reporter, v1alpha1.IncidentTypeNodeFailed, "")),
				HaveField("Operation", metav1.ManagedFieldsOperationApply))))
	})

	It("writes nothing and creates the reports for a call that opens nothing on a node with no Incident",
		func(ctx SpecContext) {
			name := uniqueName("nothing-open")
			createNode(ctx, name)
			cleanupIncident(name)

			end, information := recovery(name, "DeviceFellOffBus"), info(name, "GpuTemperatureHigh")
			Expect(report(ctx, newService(true), name, end, information)).To(Succeed())

			expectNoIncident(ctx, name)
			expectReport(ctx, name, end)
			expectReport(ctx, name, information)
		})

	It("refuses with Unavailable the write to an Incident with no nodeMeta, which only the service creates",
		func(ctx SpecContext) {
			name := uniqueName("no-node-meta")
			createNode(ctx, name)
			cleanupIncident(name)

			spec := (&IncidentService{}).emptySpec(name, "")
			spec.NodeMeta = nil
			Expect(env.Client.Create(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec})).
				To(Succeed())
			before := getIncident(ctx, name)

			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).
				To(beStatus(codes.Unavailable, ErrRefused.Error()))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
		})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_EarlierNode_ReturnsErrEarlierNode
	It("refuses with Unavailable the write to an Incident of an earlier Node with the same name",
		func(ctx SpecContext) {
			name := uniqueName("replaced")
			createNode(ctx, name)
			cleanupIncident(name)
			Expect(env.Client.Create(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: (&IncidentService{}).emptySpec(name, "uid-of-an-earlier-node")})).To(Succeed())
			before := getIncident(ctx, name)

			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).
				To(beStatus(codes.Unavailable, "belongs to an earlier Node with the same name"))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
		})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_NoNode_AcceptsAndWritesNothing
	It("refuses with Unavailable the incidents of a Node that does not exist, and creates no Incident",
		func(ctx SpecContext) {
			name := uniqueName("no-node")
			cleanupIncident(name)

			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).
				To(beStatus(codes.Unavailable, "the Node does not exist"))
			expectNoIncident(ctx, name)
		})

	It("refuses with Unavailable each call for a deleted Incident that waits for its finalizer, and writes nothing",
		func(ctx SpecContext) {
			name := uniqueName("deleting")
			createNode(ctx, name)
			cleanupIncident(name)
			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			incident := getIncident(ctx, name)
			controllerutil.AddFinalizer(incident, v1alpha1.NodeConditionsFinalizer)
			Expect(env.Client.Update(ctx, incident)).To(Succeed())
			Expect(env.Client.Delete(ctx, incident)).To(Succeed())
			deleting := getIncident(ctx, name)

			for _, call := range []*incidentv1.Incident{failure(name, "DeviceFellOffBus"), failure(name, "GpuXidError"),
				recovery(name, "DeviceFellOffBus")} {
				Expect(report(ctx, newService(false), name, call)).To(beStatus(codes.Unavailable,
					"the Incident is deleted"))
			}

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleting.ResourceVersion))

			controllerutil.RemoveFinalizer(deleting, v1alpha1.NodeConditionsFinalizer)
			Expect(env.Client.Update(ctx, deleting)).To(Succeed())
			Eventually(ctx, func() bool {
				return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))
			}).Should(BeTrue())

			Expect(report(ctx, newService(false), name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(getIncident(ctx, name).UID).NotTo(Equal(deleting.UID))
		})

	DescribeTable("writes nothing for a call that changes nothing",
		func(ctx SpecContext, agent string, incident func(string) *incidentv1.Incident) {
			name := uniqueName("no-change")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"),
				deviceFailure("GpuXidError", "GPU-0"))).To(Succeed())
			version := getIncident(ctx, name).ResourceVersion

			Expect(reportAs(ctx, service, agent, name, incident(name))).To(Succeed())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		},
		Entry("a failure that the Incident already has", reporter, func(name string) *incidentv1.Incident {
			return failure(name, "DeviceFellOffBus")
		}),
		Entry("the recovery of a fault that the Incident does not have", reporter,
			func(name string) *incidentv1.Incident {
				return recovery(name, "NvLinkDown")
			}),
		Entry("the recovery of a device that has no impact", reporter, func(string) *incidentv1.Incident {
			return resolved(deviceFailure("GpuXidError", "GPU-1"))
		}),
		Entry("the recovery of the fault by another agent: each agent owns its impacts", otherAgent,
			func(name string) *incidentv1.Incident {
				return recovery(name, "DeviceFellOffBus")
			}),
	)

	It("reads no Node for a call that changes nothing", func(ctx SpecContext) {
		name := uniqueName("no-read")
		cleanupIncident(name)

		var reads atomic.Int32

		service := serviceOf(env.Client, nodeReadCounter(&reads), false, nil)
		Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(reads.Load()).To(BeZero(), "the reads of the Node for a node with no Incident and no Node")

		createNode(ctx, name)
		Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		version := getIncident(ctx, name).ResourceVersion

		Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(report(ctx, service, name, recovery(name, "GpuXidError"))).To(Succeed())
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		Expect(reads.Load()).To(BeZero(), "the reads of the Node for an Incident that the calls do not change")
	})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_SpecChangedByOtherWriter_ReadsAgainAndWrites
	It("keeps the writes of two replicas that write the calls of two agents to one Incident at the same time",
		func(ctx SpecContext) {
			name := uniqueName("replicas")
			node := createNode(ctx, name)
			cleanupIncident(name)
			errs := make(chan error, 2)

			var wg sync.WaitGroup

			for _, agent := range []string{reporter, otherAgent} {
				replica := newService(false)
				wg.Go(func() { errs <- reportRetried(ctx, replica, agent, name, failure(name, "DeviceFellOffBus")) })
			}

			wg.Wait()
			close(errs)

			for err := range errs {
				Expect(err).NotTo(HaveOccurred())
			}

			incident := getIncident(ctx, name)
			Expect(incident.Spec.NodeMeta).To(Equal(&v1alpha1.NodeMeta{Name: name, UID: node.UID}))
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", ConsistOf(
				HaveField("Reason", reporter+"/DeviceFellOffBus"),
				HaveField("Reason", otherAgent+"/DeviceFellOffBus"))))
		})

	It("replies Unavailable to a call that loses a race with another write, and writes the call that the caller sends "+
		"again", func(ctx SpecContext) {
		name := uniqueName("conflict")
		createNode(ctx, name)
		cleanupIncident(name)

		service := newService(false)
		Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

		var applies atomic.Int32

		racing := serviceOf(interceptor.NewClient(env.Client, interceptor.Funcs{Apply: func(
			ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration,
			opts ...client.ApplyOption) error {
			if applies.Add(1) == 1 {
				Expect(report(ctx, service, name, failure(name, "NvLinkDown"))).To(Succeed())
			}

			return c.Apply(ctx, obj, opts...)
		}}), env.Client, false, nil)
		Expect(report(ctx, racing, name, failure(name, "GpuXidError"))).To(beStatus(codes.Unavailable,
			"send the call again"))
		Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
			ConsistOf(beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				beImpact("", "NvLinkDown", false, "REBOOT"))))

		Expect(report(ctx, racing, name, failure(name, "GpuXidError"))).To(Succeed())

		Expect(applies.Load()).To(BeEquivalentTo(2), "the applies of the call and of its second send")
		Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
			ConsistOf(beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				beImpact("", "NvLinkDown", false, "REBOOT"), beImpact("", "GpuXidError", false, "REBOOT"))))
	})

	It("refuses with Unavailable a call that gives the Incident a 9th impact, keeps the Incident as it is, and "+
		"counts an invalid write", func(ctx SpecContext) {
		name := uniqueName("full")
		createNode(ctx, name)
		cleanupIncident(name)

		eight := []*incidentv1.Incident{deviceFailure("GpuXidError", "gpu-0", "gpu-1", "gpu-2", "gpu-3")}
		for i := range 4 {
			eight = append(eight, failure(name, fmt.Sprintf("NodeCheck%d", i)))
		}

		service := newService(false)
		Expect(report(ctx, service, name, eight...)).To(Succeed())

		stored := getIncident(ctx, name)
		Expect(failureOfType(stored, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", HaveLen(4)))
		Expect(failureOfType(stored, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", HaveLen(4)))

		invalid := incidentWrites.WithLabelValues(writeInvalid)
		before := counterOf(invalid)

		err := report(ctx, service, name, deviceFailure("GpuXidError", "gpu-4"))
		Expect(err).To(beStatus(codes.Unavailable, ErrRefused.Error()))
		Expect(status.Convert(err).Message()).To(ContainSubstring(fmt.Sprintf("an Incident has at most %d impacts",
			v1alpha1.MaxEntities)))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(stored.ResourceVersion))
		Expect(counterOf(invalid)).To(Equal(before + 1))
	})
})
