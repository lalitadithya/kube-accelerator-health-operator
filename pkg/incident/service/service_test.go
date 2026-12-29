package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/override"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// The agents of the calls of the specs: the service accounts of two health checks, as namespace/name.
const (
	// agent is the agent of most calls.
	agent = "monitors/health-check"
	// otherAgent is a second agent, which reports for the same nodes.
	otherAgent = "monitors/other-check"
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
		key := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, key))).To(Succeed())
	})

	return node
}

// cleanupIncident deletes the Incident named name after the spec.
func cleanupIncident(name string) {
	DeferCleanup(func(ctx SpecContext) {
		key := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, key))).To(Succeed())
	})
}

// nodeImpact returns the impact of the node nodeName: the scope NODE, and the component kind node.
func nodeImpact(nodeName string) *incidentv1.Impact {
	return &incidentv1.Impact{
		Scope:         incidentv1.ScopeType_NODE,
		ComponentKind: incidentv1.ComponentKindNode,
		Identifier:    &incidentv1.Impact_Name{Name: nodeName},
	}
}

// failure is a critical failure of the node nodeName, as a health check reports it, with the reason.
func failure(nodeName, reason string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Reason: reason,
		Impact: []*incidentv1.Impact{nodeImpact(nodeName)},
		Status: incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
		},
	}
}

// resolved returns the incident as the end of its failure: the status RESOLVED, and no ladder.
func resolved(incident *incidentv1.Incident) *incidentv1.Incident {
	incident.Status = incidentv1.IncidentStatus_RESOLVED
	incident.RemediationLadder = nil

	return incident
}

// recovery returns the RESOLVED incident of a failure of the node nodeName with the reason.
func recovery(nodeName, reason string) *incidentv1.Incident {
	return resolved(failure(nodeName, reason))
}

// newService returns an IncidentService with the client of the suite, the history, and no policies: no rule skips.
func newService(history bool) *IncidentService {
	return serviceOf(env.Client, env.Client, history, nil)
}

// serviceOf returns an IncidentService of the clients, the history, the policies and reportWait, or fails the spec.
func serviceOf(
	apiClient client.Client,
	nodes client.Reader,
	history bool,
	policies *pipelinepolicy.Policies,
) *IncidentService {
	GinkgoHelper()

	incidentService, err := NewIncidentService(context.Background(), apiClient, nodes, history, policies)
	Expect(err).NotTo(HaveOccurred())

	incidentService.historyWait = reportWait

	return incidentService
}

// reportWait is the wait for the history of the services of the specs: longer than a report write on a busy host.
const reportWait = time.Minute

// callerContext returns ctx with the caller that the authorization gives to a call of the agent for the node.
func callerContext(ctx context.Context, agent, nodeName string) context.Context {
	return grpcauth.ContextWithCaller(ctx, &grpcauth.Caller{Node: nodeName, Agent: agent})
}

// reportAs sends the incidents to incidentService in one call of the agent for the node.
func reportAs(
	ctx context.Context,
	incidentService *IncidentService,
	agent string,
	nodeName string,
	incidents ...*incidentv1.Incident,
) error {
	call := &incidentv1.Incidents{Version: 1, Incidents: incidents}
	_, err := incidentService.Report(callerContext(ctx, agent, nodeName), call)

	return err
}

// report sends the incidents to incidentService in one call of the agent for the node.
func report(
	ctx context.Context,
	incidentService *IncidentService,
	nodeName string,
	incidents ...*incidentv1.Incident,
) error {
	return reportAs(ctx, incidentService, agent, nodeName, incidents...)
}

// reportRetried sends the call of the agent again while it gets Unavailable, as a caller does after a lost race.
func reportRetried(
	ctx context.Context,
	incidentService *IncidentService,
	agent string,
	nodeName string,
	incidents ...*incidentv1.Incident,
) error {
	return retry.OnError(
		retry.DefaultBackoff,
		func(err error) bool { return status.Code(err) == codes.Unavailable },
		func() error { return reportAs(ctx, incidentService, agent, nodeName, incidents...) },
	)
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// nodeReadCounter returns a client that counts its reads of the metadata of a Node.
func nodeReadCounter(reads *atomic.Int32) client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{
		Get: func(
			ctx context.Context,
			wrapped client.WithWatch,
			key client.ObjectKey,
			obj client.Object,
			opts ...client.GetOption,
		) error {
			if _, ok := obj.(*metav1.PartialObjectMetadata); ok {
				reads.Add(1)
			}

			return wrapped.Get(ctx, key, obj, opts...)
		},
	})
}

// forbiddenClient returns a client of a user with no permission: the API server refuses each of its requests.
func forbiddenClient() client.Client {
	GinkgoHelper()

	config := rest.CopyConfig(env.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: "nobody"}

	forbidden, err := client.New(config, client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	return forbidden
}

// beStatus succeeds for a gRPC error with the code, and with message in its message.
func beStatus(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

// beImpact succeeds for an impact of the agent with the entity, the reason, the state, and the actions of a ladder.
func beImpact(entity, reason string, resolved bool, actions ...string) OmegaMatcher {
	ladder := make([]any, 0, len(actions))
	for _, action := range actions {
		ladder = append(ladder, HaveField("Action", action))
	}

	return And(
		HaveField("Entity", entity),
		HaveField("Reason", reason),
		HaveField("Agent", agent),
		HaveField("Resolved", resolved),
		HaveField("RecoveryLadder", HaveExactElements(ladder...)),
	)
}

// appliedFields returns the fields of the Incident that the apply of the manager owns, in the JSON of managedFields.
func appliedFields(incident *incidentv1alpha1.Incident, manager string) string {
	GinkgoHelper()

	var fields []string

	for _, managed := range incident.ManagedFields {
		applyOfManager := managed.Manager == manager && managed.Operation == metav1.ManagedFieldsOperationApply
		if applyOfManager && managed.FieldsV1 != nil {
			fields = append(fields, string(managed.FieldsV1.Raw))
		}
	}

	Expect(fields).To(HaveLen(1), "the applies of %s", manager)

	return fields[0]
}

// longOverrideRule is an OverrideConfiguration with a rule of 110 iterations: CEL checks the end of the call after 100.
const longOverrideRule = `apiVersion: accelerator-health.node.x-k8s.io/v1alpha1
kind: OverrideConfiguration
metadata:
  name: override-rules
spec:
  rules:
  - name: long-rule
    when: "[1, 2, 3, 4, 5, 6, 7, 8, 9, 10].exists(a, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10].exists(b, a * b < 0))"
    override:
      status: INFO
`

var _ = Describe("The writes of the incident service", func() {
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_EarlierNode_ReturnsErrEarlierNode
	It("refuses with Unavailable the write to an Incident of an earlier Node with the same name",
		func(ctx SpecContext) {
			name := uniqueName("replaced")
			createNode(ctx, name)
			cleanupIncident(name)

			earlier := (&IncidentService{}).emptyIncident(name)
			earlier.Spec.NodeMeta.UID = "uid-of-an-earlier-node"
			Expect(env.Client.Create(ctx, earlier)).To(Succeed())
			before := getIncident(ctx, name)

			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).
				To(beStatus(codes.Unavailable, "belongs to an earlier Node with the same name"))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
		})

	It("refuses with Unavailable the incidents of a Node that does not exist, and creates no Incident",
		func(ctx SpecContext) {
			name := uniqueName("no-node")
			cleanupIncident(name)

			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).
				To(beStatus(codes.Unavailable, "the Node does not exist"))
			expectNoIncident(ctx, name)
		})

	It("refuses with Unavailable each call that changes an impact of a deleted Incident that waits for its finalizer, "+
		"and writes nothing; it takes a call of INFO and dry-run incidents into the history",
		func(ctx SpecContext) {
			name := uniqueName("deleting")
			createNode(ctx, name)
			cleanupIncident(name)
			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			incident := getIncident(ctx, name)
			controllerutil.AddFinalizer(incident, incidentv1alpha1.NodeConditionsFinalizer)
			Expect(env.Client.Update(ctx, incident)).To(Succeed())
			Expect(env.Client.Delete(ctx, incident)).To(Succeed())
			deleting := getIncident(ctx, name)

			refused := []*incidentv1.Incident{
				failure(name, "DeviceFellOffBus"),
				failure(name, "GpuXidError"),
				recovery(name, "DeviceFellOffBus"),
			}
			for _, reported := range refused {
				Expect(report(ctx, newService(false), name, reported)).To(beStatus(codes.Unavailable, "the Incident is deleted"))
			}

			information := info(name, "GpuTemperatureHigh")
			test := dryRun(failure(name, "GpuXidError"))
			Expect(report(ctx, newService(true), name, information, test)).To(Succeed())
			expectReport(ctx, name, information)
			expectReport(ctx, name, test)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleting.ResourceVersion))

			controllerutil.RemoveFinalizer(deleting, incidentv1alpha1.NodeConditionsFinalizer)
			Expect(env.Client.Update(ctx, deleting)).To(Succeed())
			Eventually(ctx, func() bool {
				return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &incidentv1alpha1.Incident{}))
			}).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(BeTrue())

			Expect(report(ctx, newService(false), name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(getIncident(ctx, name).UID).NotTo(Equal(deleting.UID))
		})

	DescribeTable("replies with the code of the end of a call that ends before its write",
		func(ctx SpecContext, end func(context.Context) context.Context, code codes.Code) {
			name := uniqueName("ended")
			createNode(ctx, name)
			cleanupIncident(name)

			err := report(end(ctx), newService(false), name, failure(name, "DeviceFellOffBus"))

			Expect(status.Code(err)).To(Equal(code), "%v", err)
			expectNoIncident(ctx, name)
		},
		Entry("a cancelled call", func(ctx context.Context) context.Context {
			cancelled, cancel := context.WithCancel(ctx)
			cancel()

			return cancelled
		}, codes.Canceled),
		Entry("a call after its deadline", func(ctx context.Context) context.Context {
			late, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
			DeferCleanup(cancel)

			return late
		}, codes.DeadlineExceeded),
	)

	It("replies with the code of the end of a call that ends while an override rule runs, and writes nothing",
		func(ctx SpecContext) {
			name := uniqueName("interrupted")
			createNode(ctx, name)
			cleanupIncident(name)

			file := filepath.Join(GinkgoT().TempDir(), "overrides.yaml")
			Expect(os.WriteFile(file, []byte(longOverrideRule), 0o600)).To(Succeed())

			overrides, err := override.Load(file)
			Expect(err).NotTo(HaveOccurred())

			incidentService, err := NewIncidentService(ctx, env.Client, env.Client, false, nil, WithOverrides(overrides))
			Expect(err).NotTo(HaveOccurred())

			cancelled, cancel := context.WithCancel(ctx)
			cancel()

			err = report(cancelled, incidentService, name, failure(name, "DeviceFellOffBus"))
			Expect(status.Code(err)).To(Equal(codes.Canceled), "%v", err)
			expectNoIncident(ctx, name)

			Expect(report(ctx, incidentService, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		})

	It("replies Internal to a call when the API server forbids the writes of the apiserver, and writes nothing",
		func(ctx SpecContext) {
			name := uniqueName("forbidden")
			createNode(ctx, name)
			cleanupIncident(name)

			forbidden := serviceOf(forbiddenClient(), env.Client, false, nil)

			err := report(ctx, forbidden, name, failure(name, "DeviceFellOffBus"))
			Expect(err).To(beStatus(codes.Internal, "forbidden"))
			expectNoIncident(ctx, name)
		})

	DescribeTable("writes nothing for a call that changes nothing",
		func(ctx SpecContext, callAgent string, newIncident func(string) *incidentv1.Incident) {
			name := uniqueName("no-change")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"), deviceFailure("GpuXidError", "GPU-0"))).
				To(Succeed())
			version := getIncident(ctx, name).ResourceVersion

			Expect(reportAs(ctx, service, callAgent, name, newIncident(name))).To(Succeed())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		},
		Entry(
			"the recovery of an impact that the Incident does not have",
			agent,
			func(name string) *incidentv1.Incident {
				return recovery(name, "NvLinkDown")
			},
		),
		Entry(
			"the recovery of a device that has no impact",
			agent,
			func(string) *incidentv1.Incident {
				return resolved(deviceFailure("GpuXidError", "GPU-1"))
			},
		),
		Entry(
			"the recovery of the impact by another agent: each agent owns its impacts",
			otherAgent,
			func(name string) *incidentv1.Incident {
				return recovery(name, "DeviceFellOffBus")
			},
		),
	)

	It("reads no Node for a call that changes nothing", func(ctx SpecContext) {
		name := uniqueName("no-read")
		cleanupIncident(name)

		var reads atomic.Int32

		service := serviceOf(env.Client, nodeReadCounter(&reads), false, nil)
		Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(reads.Load()).To(BeZero(), "the reads of the Node for a node with no Incident and no Node")
		expectNoIncident(ctx, name)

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

			for _, replicaAgent := range []string{agent, otherAgent} {
				replica := newService(false)

				wg.Go(func() { errs <- reportRetried(ctx, replica, replicaAgent, name, failure(name, "DeviceFellOffBus")) })
			}

			wg.Wait()
			close(errs)

			for err := range errs {
				Expect(err).NotTo(HaveOccurred())
			}

			incident := getIncident(ctx, name)
			Expect(incident.Spec.NodeMeta).To(Equal(&incidentv1alpha1.NodeMeta{Name: name, UID: node.UID}))

			impactsOfBoth := ConsistOf(
				And(HaveField("Reason", "DeviceFellOffBus"), HaveField("Agent", agent)),
				And(HaveField("Reason", "DeviceFellOffBus"), HaveField("Agent", otherAgent)),
			)
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", impactsOfBoth))
		})

	It("replies Unavailable to a call that loses a race with another write, and writes the call that the caller sends "+
		"again",
		func(ctx SpecContext) {
			name := uniqueName("conflict")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			var applies atomic.Int32

			reportBeforeApply := interceptor.NewClient(env.Client, interceptor.Funcs{
				Apply: func(
					ctx context.Context,
					wrapped client.WithWatch,
					obj runtime.ApplyConfiguration,
					opts ...client.ApplyOption,
				) error {
					if applies.Add(1) == 1 {
						Expect(report(ctx, service, name, failure(name, "NvLinkDown"))).To(Succeed())
					}

					return wrapped.Apply(ctx, obj, opts...)
				},
			})
			racing := serviceOf(reportBeforeApply, env.Client, false, nil)
			Expect(report(ctx, racing, name, failure(name, "GpuXidError"))).To(
				beStatus(codes.Unavailable, "another write changed the Incident"),
			)

			impactsBeforeResend := ConsistOf(
				beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				beImpact("", "NvLinkDown", false, "REBOOT"),
			)
			nodeFailed := entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", impactsBeforeResend))

			Expect(report(ctx, racing, name, failure(name, "GpuXidError"))).To(Succeed())

			Expect(applies.Load()).To(BeEquivalentTo(2), "the applies of the call and of its second send")

			impactsAfterResend := ConsistOf(
				beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				beImpact("", "NvLinkDown", false, "REBOOT"),
				beImpact("", "GpuXidError", false, "REBOOT"),
			)
			nodeFailed = entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", impactsAfterResend))
		})

	It("refuses with FailedPrecondition a call that gives the Incident a 9th impact, and keeps the Incident as it is",
		func(ctx SpecContext) {
			name := uniqueName("full")
			createNode(ctx, name)
			cleanupIncident(name)

			eight := []*incidentv1.Incident{deviceFailure("GpuXidError", "gpu-0", "gpu-1", "gpu-2", "gpu-3")}
			for checkNumber := range 4 {
				eight = append(eight, failure(name, fmt.Sprintf("NodeCheck%d", checkNumber)))
			}

			service := newService(false)
			Expect(report(ctx, service, name, eight...)).To(Succeed())

			stored := getIncident(ctx, name)
			Expect(entryOfType(stored, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", HaveLen(4)))
			Expect(entryOfType(stored, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", HaveLen(4)))

			err := report(ctx, service, name, deviceFailure("GpuXidError", "gpu-4"))
			Expect(err).To(beStatus(codes.FailedPrecondition, ErrRefused.Error()))

			capMessage := fmt.Sprintf("an Incident has at most %d impacts", incidentv1alpha1.MaxEntities)
			Expect(status.Convert(err).Message()).To(ContainSubstring(capMessage))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(stored.ResourceVersion))
		})
})
