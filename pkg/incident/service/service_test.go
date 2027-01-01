package service

import (
	"context"
	"fmt"
	"net/http"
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
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// The agents of the calls of the specs: the service accounts of two health checks, as namespace/name.
const (
	// agent is the agent of most calls.
	agent = "monitors/health-check"
	// otherAgent is a second agent, which reports for the same nodes.
	otherAgent = "monitors/other-check"
)

// holdFinalizer keeps a deleted Incident of a spec, as the finalizer of a controller does.
const holdFinalizer = "accelerator-health.node.x-k8s.io/spec-hold"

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

// resolved returns the incident with the status RESOLVED, and no ladder.
func resolved(incident *incidentv1.Incident) *incidentv1.Incident {
	incident.Status = incidentv1.IncidentStatus_RESOLVED
	incident.RemediationLadder = nil

	return incident
}

// resolvedReport returns the RESOLVED incident of a failure of the node nodeName with the reason.
func resolvedReport(nodeName, reason string) *incidentv1.Incident {
	return resolved(failure(nodeName, reason))
}

// newService returns an IncidentService with the client of the suite, the history, and no policies: no rule skips.
func newService(history bool) *IncidentService {
	return serviceOf(env.Client, env.Config, env.Client, history, nil)
}

// serviceOf returns an IncidentService of the clients, the history, the policies and reportWait, or fails the spec.
func serviceOf(
	apiClient client.Client,
	incidents *rest.Config,
	nodes client.Reader,
	history bool,
	policies *pipelinepolicy.Policies,
) *IncidentService {
	GinkgoHelper()

	incidentService, err := NewIncidentService(context.Background(), apiClient, incidents, nodes, history, policies)
	Expect(err).NotTo(HaveOccurred())

	incidentService.historyWait = reportWait

	return incidentService
}

// reportWait is the wait for the history of the services of the specs: longer than a report write on a busy host.
const reportWait = time.Minute

// callerContext returns ctx with the caller that the authorization gives to a call of the agent for the node.
func callerContext(ctx context.Context, agent, nodeName string) context.Context {
	return authn.ContextWithCaller(ctx, &authn.Caller{Node: nodeName, Agent: agent})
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

var _ = Describe("The Incidents in the CRD mode", func() {
	It("have a required nodeMeta: the API server refuses an Incident with no nodeMeta",
		func(ctx SpecContext) {
			name := uniqueName("no-node-meta")
			cleanupIncident(name)

			err := env.Client.Create(ctx, &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "the error %v", err)
			Expect(err).To(MatchError(ContainSubstring("spec.nodeMeta: Required value")))
		})
})

var _ = Describe("The writes of the incident service", func() {
	DescribeTable("writes the impacts of a call into the stored Incident with no check of its Node, and replies OK",
		func(ctx SpecContext, store func(ctx context.Context, stored *incidentv1alpha1.Incident)) {
			name := uniqueName("stored")
			node := createNode(ctx, name)
			cleanupIncident(name)

			stored := (&IncidentService{}).emptyIncident(name)
			stored.Spec.NodeMeta.UID = node.UID
			store(ctx, stored)

			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			nodeFailed := findEntry(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", ConsistOf(beImpact("", "DeviceFellOffBus", false, "REBOOT"))))
		},
		Entry(
			"the Incident of an earlier Node with the same name, which the garbage collector deletes",
			func(ctx context.Context, stored *incidentv1alpha1.Incident) {
				stored.Spec.NodeMeta.UID = "uid-of-an-earlier-node"
				Expect(env.Client.Create(ctx, stored)).To(Succeed())
			},
		),
		Entry(
			"a deleted Incident that waits for its finalizer",
			func(ctx context.Context, stored *incidentv1alpha1.Incident) {
				stored.Finalizers = []string{holdFinalizer}
				Expect(env.Client.Create(ctx, stored)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					release := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))
					key := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: stored.Name}}
					Expect(client.IgnoreNotFound(env.Client.Patch(ctx, key, release))).To(Succeed())
				})

				Expect(env.Client.Delete(ctx, stored)).To(Succeed())
			},
		),
	)

	It("replies DeadlineExceeded to a call that ends before its write, and writes nothing", func(ctx SpecContext) {
		name := uniqueName("ended")
		createNode(ctx, name)
		cleanupIncident(name)

		late, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
		DeferCleanup(cancel)

		err := report(late, newService(false), name, failure(name, "DeviceFellOffBus"))

		Expect(status.Code(err)).To(Equal(codes.DeadlineExceeded), "%v", err)
		expectNoIncident(ctx, name)
	})

	It("replies Unavailable at once to a call whose read of the Incident gets a 429 with a Retry-After, with no sleep",
		func(ctx SpecContext) {
			name := uniqueName("too-many")
			createNode(ctx, name)

			busy := testenv.BusyServer()
			DeferCleanup(busy.Close)

			call, cancel := context.WithTimeout(ctx, 10*time.Second)
			DeferCleanup(cancel)

			start := time.Now()
			err := report(call, serviceOf(env.Client, &rest.Config{Host: busy.URL}, env.Client, false, nil), name,
				failure(name, "GpuXidError"))

			Expect(err).To(beStatus(codes.Unavailable, "the kube-apiserver has too many requests"))
			Expect(time.Since(start)).To(BeNumerically("<", 5*time.Second), "the call does not wait for the Retry-After")
		})

	DescribeTable("writes nothing for a call that changes nothing",
		func(ctx SpecContext, callAgent string, newCall func(string) []*incidentv1.Incident) {
			name := uniqueName("no-change")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"), deviceFailure("GpuXidError", "GPU-0"))).
				To(Succeed())
			version := getIncident(ctx, name).ResourceVersion

			Expect(reportAs(ctx, service, callAgent, name, newCall(name)...)).To(Succeed())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		},
		Entry(
			"the RESOLVED of a device that has no impact, and the CRITICAL of the device that has one",
			agent,
			func(string) []*incidentv1.Incident {
				return []*incidentv1.Incident{
					deviceFailure("GpuXidError", "GPU-0"),
					resolved(deviceFailure("GpuXidError", "GPU-1")),
				}
			},
		),
		Entry(
			"the RESOLVED of the impact by another agent: each agent owns its impacts",
			otherAgent,
			func(name string) []*incidentv1.Incident {
				return []*incidentv1.Incident{resolvedReport(name, "DeviceFellOffBus")}
			},
		),
	)

	It("reads no Node for a call with no unresolved impact on a node with no Incident", func(ctx SpecContext) {
		name := uniqueName("no-read")
		cleanupIncident(name)

		var reads atomic.Int32

		service := serviceOf(env.Client, env.Config, nodeReadCounter(&reads), false, nil)
		Expect(report(ctx, service, name, resolvedReport(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(reads.Load()).To(BeZero(), "the reads of the Node for a node with no Incident and no Node")
		expectNoIncident(ctx, name)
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
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", impactsOfBoth))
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

			reportBeforeApply := rest.CopyConfig(env.Config)
			reportBeforeApply.Wrap(func(next http.RoundTripper) http.RoundTripper {
				return roundTripperFunc(func(request *http.Request) (*http.Response, error) {
					if request.Method == http.MethodPatch && applies.Add(1) == 1 {
						Expect(report(ctx, service, name, failure(name, "NvLinkDown"))).To(Succeed())
					}

					return next.RoundTrip(request)
				})
			})
			racing := serviceOf(env.Client, reportBeforeApply, env.Client, false, nil)
			Expect(report(ctx, racing, name, failure(name, "GpuXidError"))).To(
				beStatus(codes.Unavailable, "another write changed the Incident"),
			)

			impactsBeforeResend := ConsistOf(
				beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				beImpact("", "NvLinkDown", false, "REBOOT"),
			)
			nodeFailed := findEntry(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", impactsBeforeResend))

			Expect(report(ctx, racing, name, failure(name, "GpuXidError"))).To(Succeed())

			Expect(applies.Load()).To(BeEquivalentTo(2), "the applies of the call and of its second send")

			impactsAfterResend := ConsistOf(
				beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				beImpact("", "NvLinkDown", false, "REBOOT"),
				beImpact("", "GpuXidError", false, "REBOOT"),
			)
			nodeFailed = findEntry(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", impactsAfterResend))
		})

	DescribeTable("refuses with FailedPrecondition a call that gives the Incident a 9th impact, also in an entry that no "+
		"rule selects, and keeps the Incident as it is",
		func(
			ctx SpecContext,
			serviceFor func(ctx context.Context) *IncidentService,
			ninth func(nodeName string) []*incidentv1.Incident,
		) {
			name := uniqueName("full")
			createNode(ctx, name)
			cleanupIncident(name)

			eight := []*incidentv1.Incident{deviceFailure("GpuXidError", "gpu-0", "gpu-1", "gpu-2", "gpu-3")}
			for checkNumber := range 4 {
				eight = append(eight, failure(name, fmt.Sprintf("NodeCheck%d", checkNumber)))
			}

			service := serviceFor(ctx)
			Expect(report(ctx, service, name, eight...)).To(Succeed())

			stored := getIncident(ctx, name)
			Expect(findEntry(stored, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", HaveLen(4)))
			Expect(findEntry(stored, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", HaveLen(4)))

			err := report(ctx, service, name, ninth(name)...)
			Expect(err).To(beStatus(codes.FailedPrecondition, ErrRefused.Error()))

			capMessage := fmt.Sprintf("an Incident has at most %d impacts", incidentv1alpha1.MaxEntities)
			Expect(status.Convert(err).Message()).To(ContainSubstring(capMessage))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(stored.ResourceVersion))
		},
		Entry(
			"a 9th device of a reason of the call",
			func(context.Context) *IncidentService { return newService(false) },
			func(string) []*incidentv1.Incident {
				return []*incidentv1.Incident{deviceFailure("GpuXidError", "gpu-0", "gpu-1", "gpu-2", "gpu-3", "gpu-4")}
			},
		),
		Entry(
			"a 9th impact in an entry that no rule selects",
			func(ctx context.Context) *IncidentService {
				createPolicy(ctx, expressionRule("failures", "incident.type in ['DeviceFailed', 'NodeFailed']"))

				return serviceOf(env.Client, env.Config, env.Client, false, loadPolicies(ctx))
			},
			func(nodeName string) []*incidentv1.Incident {
				return []*incidentv1.Incident{warning(failure(nodeName, "NodeCheck4"))}
			},
		),
	)
})
