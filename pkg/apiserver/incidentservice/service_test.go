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
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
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

// failure is a critical failure of the node named node, as a health check reports it, with the reason.
func failure(node, reason string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: ComponentKindNode,
			Identifier: &incidentv1.Impact_Name{Name: node}, Node: node},
		Agent:  "health-check",
		Reason: reason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
		},
	}
}

// recovery is the end of the failure of failure.
func recovery(node, reason string) *incidentv1.Incident {
	incident := failure(node, reason)
	incident.Status = incidentv1.IncidentStatus_RESOLVED
	incident.RecoveryLadder = nil

	return incident
}

// newService returns an IncidentService with the client of the suite, the history, and no safeguards.
func newService(history bool) *IncidentService {
	return NewIncidentService(env.Client, env.Client, history, nil)
}

// report sends the incidents to s in one batch.
func report(ctx context.Context, s *IncidentService, incidents ...*incidentv1.Incident) error {
	_, err := s.Report(ctx, &incidentv1.Incidents{Version: 1, Incidents: incidents})

	return err
}

// reportAgain sends the incidents to s in one batch twice: the reply of the second batch waits for its reports.
func reportAgain(ctx context.Context, s *IncidentService, incidents ...*incidentv1.Incident) error {
	if err := report(ctx, s, incidents...); err != nil {
		return err
	}

	return report(ctx, s, incidents...)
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

// beUnavailable succeeds for the gRPC error Unavailable with message in its message.
func beUnavailable(message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(codes.Unavailable)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

var _ = Describe("The writes of the incident service", func() {
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_NewFault_CreatesObjectOwnedByNode
	It("creates an Incident with the nodeMeta of its Node: the name and the UID of the Node", func(ctx SpecContext) {
		name := uniqueName("node")
		node := createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())

		incident := getIncident(ctx, name)
		Expect(incident.Spec.NodeMeta).To(Equal(&v1alpha1.NodeMeta{Name: name, UID: node.UID}))
		Expect(incident.Spec.Incidents).To(HaveLen(1))
	})

	It("sets the nodeMeta of the Node in an Incident that has none", func(ctx SpecContext) {
		name := uniqueName("no-node-meta")
		node := createNode(ctx, name)
		cleanupIncident(name)
		Expect(env.Client.Create(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())

		Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())

		Expect(getIncident(ctx, name).Spec.NodeMeta).To(Equal(&v1alpha1.NodeMeta{Name: name, UID: node.UID}))
	})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_EarlierNode_ReturnsErrEarlierNode
	It("refuses with Unavailable the write to an Incident of an earlier Node with the same name",
		func(ctx SpecContext) {
			name := uniqueName("replaced")
			createNode(ctx, name)
			cleanupIncident(name)
			Expect(env.Client.Create(ctx, &v1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: v1alpha1.IncidentSpec{
					NodeMeta: &v1alpha1.NodeMeta{Name: name, UID: "uid-of-an-earlier-node"},
				},
			})).To(Succeed())
			before := getIncident(ctx, name)

			Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).
				To(beUnavailable("belongs to an earlier Node with the same name"))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
		})

	It("refuses an incident with no agent with InvalidArgument, and creates no Incident", func(ctx SpecContext) {
		name := uniqueName("no-agent")
		createNode(ctx, name)
		cleanupIncident(name)

		noAgent := failure(name, "DeviceFellOffBus")
		noAgent.Agent = ""

		err := report(ctx, newService(false), noAgent)
		Expect(status.Code(err)).To(Equal(codes.InvalidArgument), "error: %v", err)
		Expect(status.Convert(err).Message()).To(ContainSubstring(errNoAgent.Error()))
		expectNoIncident(ctx, name)
	})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_NoNode_AcceptsAndWritesNothing
	It("refuses with Unavailable the incidents of a Node that does not exist, and creates no Incident",
		func(ctx SpecContext) {
			name := uniqueName("no-node")
			cleanupIncident(name)

			Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).
				To(beUnavailable("the Node does not exist"))
			Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))).
				To(BeTrue())
		})

	It("refuses with Unavailable a failure for a deleted Incident that waits for its finalizer, and accepts a recovery",
		func(ctx SpecContext) {
			name := uniqueName("deleting")
			createNode(ctx, name)
			cleanupIncident(name)
			Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())

			incident := getIncident(ctx, name)
			controllerutil.AddFinalizer(incident, v1alpha1.NodeConditionsFinalizer)
			Expect(env.Client.Update(ctx, incident)).To(Succeed())
			Expect(env.Client.Delete(ctx, incident)).To(Succeed())
			deleting := getIncident(ctx, name)

			for _, reason := range []string{"DeviceFellOffBus", "GpuXidError"} {
				Expect(report(ctx, newService(false), failure(name, reason))).
					To(beUnavailable("the Incident is deleted"))
			}

			Expect(report(ctx, newService(false), recovery(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleting.ResourceVersion))

			controllerutil.RemoveFinalizer(deleting, v1alpha1.NodeConditionsFinalizer)
			Expect(env.Client.Update(ctx, deleting)).To(Succeed())
			Eventually(ctx, func() bool {
				return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))
			}).Should(BeTrue())

			Expect(report(ctx, newService(false), failure(name, "GpuXidError"))).To(Succeed())
			Expect(getIncident(ctx, name).UID).NotTo(Equal(deleting.UID))
		})

	DescribeTable("reads no Node and writes nothing for a batch that changes nothing",
		func(ctx SpecContext, existing bool, incident func(string) *incidentv1.Incident) {
			name := uniqueName("no-change")
			cleanupIncident(name)

			var version string

			if existing {
				createNode(ctx, name)
				Expect(report(ctx, newService(false), failure(name, "DeviceFellOffBus"))).To(Succeed())
				version = getIncident(ctx, name).ResourceVersion
			}

			var reads atomic.Int32

			Expect(report(ctx, NewIncidentService(env.Client, nodeReadCounter(&reads), false, nil), incident(name))).
				To(Succeed())
			Expect(reads.Load()).To(BeZero())

			if existing {
				Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
			} else {
				Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))).
					To(BeTrue())
			}
		},
		Entry("the recovery of a node with no Incident and no Node", false, func(name string) *incidentv1.Incident {
			return recovery(name, "DeviceFellOffBus")
		}),
		Entry("a failure that the Incident already has", true, func(name string) *incidentv1.Incident {
			return failure(name, "DeviceFellOffBus")
		}),
		Entry("the recovery of a fault that the Incident does not have", true, func(name string) *incidentv1.Incident {
			return recovery(name, "GpuXidError")
		}),
		Entry("the recovery of the fault by another agent: the agent owns the impact", true,
			func(name string) *incidentv1.Incident {
				incident := recovery(name, "DeviceFellOffBus")
				incident.Agent = "another-health-check"

				return incident
			}),
	)

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_SpecChangedByOtherWriter_ReadsAgainAndWrites
	It("keeps the writes of two replicas that write one Incident at the same time", func(ctx SpecContext) {
		name := uniqueName("replicas")
		node := createNode(ctx, name)
		cleanupIncident(name)
		replicas := []*IncidentService{newService(false), newService(false)}
		reasons := []string{"DeviceFellOffBus", "GpuXidError"}
		errs := make([]error, len(replicas))

		var wg sync.WaitGroup

		for i, replica := range replicas {
			wg.Go(func() { errs[i] = report(ctx, replica, failure(name, reasons[i])) })
		}

		wg.Wait()

		Expect(errs).To(HaveEach(Succeed()))

		incident := getIncident(ctx, name)
		Expect(incident.Spec.NodeMeta).To(Equal(&v1alpha1.NodeMeta{Name: name, UID: node.UID}))
		Expect(incident.Spec.Incidents).To(HaveExactElements(HaveField("Impact", ConsistOf(
			HaveField("Reason", reasons[0]), HaveField("Reason", reasons[1])))))
	})
})

var _ = Describe("The RESOLVED reports of one call", func() {
	DescribeTable("keep the impact of a node entry open while an incident of the call has its reason and agent open",
		func(ctx SpecContext, order func(resolved, open *incidentv1.Incident) []*incidentv1.Incident) {
			name := uniqueName("one-call")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, gpuRebootFailure(name, "GPU-0"), gpuRebootFailure(name, "GPU-1"))).
				To(Succeed())
			Expect(report(ctx, service, order(gpuRebootRecovery(name, "GPU-0"),
				gpuRebootFailure(name, "GPU-1"))...)).To(Succeed())

			Expect(getIncident(ctx, name).Spec.Incidents).To(HaveExactElements(And(
				HaveField("Type", v1alpha1.IncidentTypeNodeFailed),
				HaveField("Impact", HaveExactElements(And(HaveField("Entity", BeNil()),
					HaveField("Resolved", false)))))))
		},
		Entry("the RESOLVED report first", func(resolved, open *incidentv1.Incident) []*incidentv1.Incident {
			return []*incidentv1.Incident{resolved, open}
		}),
		Entry("the CRITICAL report first", func(resolved, open *incidentv1.Incident) []*incidentv1.Incident {
			return []*incidentv1.Incident{open, resolved}
		}),
	)

	It("resolve the impact of a node entry when each incident of the call with its reason and agent is RESOLVED",
		func(ctx SpecContext) {
			name := uniqueName("all-resolved")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, gpuRebootFailure(name, "GPU-0"), gpuRebootFailure(name, "GPU-1"))).
				To(Succeed())
			Expect(report(ctx, service, gpuRebootRecovery(name, "GPU-0"), gpuRebootRecovery(name, "GPU-1"))).
				To(Succeed())

			Expect(getIncident(ctx, name).Spec.Incidents).To(HaveExactElements(
				HaveField("Impact", HaveExactElements(HaveField("Resolved", true)))))
		})

	It("resolve the impact of a device entry by its entity, also when the call has the reason open on another device",
		func(ctx SpecContext) {
			name := uniqueName("device-entry")
			createNode(ctx, name)
			cleanupIncident(name)

			recovered := deviceFailure(name, "GPU-0", "GpuXidError")
			recovered.Status = incidentv1.IncidentStatus_RESOLVED
			recovered.RecoveryLadder = nil

			service := newService(false)
			Expect(report(ctx, service, deviceFailure(name, "GPU-0", "GpuXidError"),
				deviceFailure(name, "GPU-1", "GpuXidError"))).To(Succeed())
			Expect(report(ctx, service, deviceFailure(name, "GPU-1", "GpuXidError"), recovered)).To(Succeed())

			Expect(getIncident(ctx, name).Spec.Incidents).To(HaveExactElements(And(
				HaveField("Type", v1alpha1.IncidentTypeDeviceFailed), HaveField("Impact", HaveExactElements(
					And(HaveField("Entity.Match", "GPU-0"), HaveField("Resolved", true)),
					And(HaveField("Entity.Match", "GPU-1"), HaveField("Resolved", false)))))))
		})
})

// gpuRebootFailure is a CRITICAL fault of a GPU of node whose first step reboots the node: a fault of the node entry.
func gpuRebootFailure(node, gpu string) *incidentv1.Incident {
	incident := deviceFailure(node, gpu, "GpuFellOffBus")
	incident.RecoveryLadder = []*incidentv1.RecoveryStep{{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}}

	return incident
}

// gpuRebootRecovery is the RESOLVED report of gpuRebootFailure, with no ladder.
func gpuRebootRecovery(node, gpu string) *incidentv1.Incident {
	incident := gpuRebootFailure(node, gpu)
	incident.Status = incidentv1.IncidentStatus_RESOLVED
	incident.RecoveryLadder = nil

	return incident
}

// impactOf succeeds for an impact of DeviceFellOffBus with the state and the one action of its ladder.
func impactOf(resolved bool, action string) OmegaMatcher {
	return And(HaveField("Reason", "DeviceFellOffBus"), HaveField("Resolved", resolved),
		HaveField("RecoveryLadder", HaveExactElements(HaveField("Action", action))))
}

var _ = Describe("The impacts of an Incident in the incident service", func() {
	It("opens a resolved impact again for a report of its fault: resolved is false again, and no impact is added",
		func(ctx SpecContext) {
			name := uniqueName("reopen")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, recovery(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(getIncident(ctx, name).Spec.Incidents).To(HaveExactElements(HaveField("Impact",
				HaveExactElements(impactOf(true, "REBOOT")))))

			Expect(report(ctx, service, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(getIncident(ctx, name).Spec.Incidents).To(HaveExactElements(HaveField("Impact",
				HaveExactElements(impactOf(false, "REBOOT")))))
		})

	It("resolves the impact of a fault that comes with a new ladder, and appends an impact with the new ladder",
		func(ctx SpecContext) {
			name := uniqueName("new-ladder")
			createNode(ctx, name)
			cleanupIncident(name)

			replace := failure(name, "DeviceFellOffBus")
			replace.RecoveryLadder = []*incidentv1.RecoveryStep{{Scope: incidentv1.ScopeType_NODE,
				SuggestedAction: "REPLACE_VM"}}

			service := newService(false)
			Expect(report(ctx, service, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, replace)).To(Succeed())

			Expect(getIncident(ctx, name).Spec.Incidents).To(HaveExactElements(HaveField("Impact",
				HaveExactElements(impactOf(true, "REBOOT"), impactOf(false, "REPLACE_VM")))))
		})

	It("refuses the 9th impact of an Incident with FailedPrecondition, keeps the 8 impacts, and counts an invalid "+
		"write", func(ctx SpecContext) {
		name := uniqueName("full")
		createNode(ctx, name)
		cleanupIncident(name)

		var eight []*incidentv1.Incident
		for i := range 4 {
			eight = append(eight, failure(name, fmt.Sprintf("NodeCheck%d", i)),
				deviceFailure(name, fmt.Sprintf("gpu-%d", i), "GpuXidError"))
		}

		service := newService(false)
		Expect(report(ctx, service, eight...)).To(Succeed())

		stored := getIncident(ctx, name)
		Expect(stored.Spec.Incidents).To(ConsistOf(HaveField("Impact", HaveLen(4)), HaveField("Impact", HaveLen(4))))

		invalid := incidentWrites.WithLabelValues(writeInvalid)
		before := counterOf(invalid)

		err := report(ctx, service, deviceFailure(name, "gpu-4", "GpuXidError"))
		Expect(status.Code(err)).To(Equal(codes.FailedPrecondition), "error: %v", err)
		Expect(status.Convert(err).Message()).To(And(ContainSubstring(ErrRefused.Error()),
			ContainSubstring(fmt.Sprintf("an Incident has at most %d impacts", v1alpha1.MaxEntities))))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(stored.ResourceVersion))
		Expect(counterOf(invalid)).To(Equal(before + 1))
	})
})
