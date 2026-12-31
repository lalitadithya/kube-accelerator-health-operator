package service

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	testingclock "k8s.io/utils/clock/testing"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/ratelimit"
)

// sender sends a call of an agent for a node to the incident service through the secondary limits.
type sender func(ctx context.Context, agent, nodeName string, incidents ...*incidentv1.Incident) error

// throughLimits returns a sender to incidentService, with secondary limits of its own.
func throughLimits(incidentService *IncidentService) sender {
	interceptor := ratelimit.NewSecondaryInterceptor(
		incidentService.RequestImpacts,
		ratelimit.DefaultSecondaryLimits,
		testingclock.NewFakePassiveClock(time.Now()),
	)

	return func(ctx context.Context, agent, nodeName string, incidents ...*incidentv1.Incident) error {
		call := &incidentv1.Incidents{Version: 1, Incidents: incidents}
		reportCall := func(ctx context.Context, req any) (any, error) {
			received, _ := req.(*incidentv1.Incidents)

			return incidentService.Report(ctx, received)
		}

		_, err := interceptor(callerContext(ctx, agent, nodeName), call, &grpc.UnaryServerInfo{}, reportCall)

		return err
	}
}

// nodeFailure returns the call of the failure GpuXidError of the node.
func nodeFailure(nodeName string) []*incidentv1.Incident {
	return []*incidentv1.Incident{failure(nodeName, "GpuXidError")}
}

// resolvedGpuXidError returns the call with the RESOLVED of the reason GpuXidError of the node.
func resolvedGpuXidError(nodeName string) []*incidentv1.Incident {
	return []*incidentv1.Incident{resolvedReport(nodeName, "GpuXidError")}
}

// nodeKey returns the key of the secondary limits of the impact GpuXidError of the node, with no agent.
func nodeKey(nodeName string) string {
	return "Node/" + nodeName + "/GpuXidError"
}

// beExhausted succeeds for the error ResourceExhausted of the impact of the agent on the node with the reason.
func beExhausted(agent, nodeName, reason string) OmegaMatcher {
	message := "the impact " + nodeName + "/Node/" + nodeName + "/" + reason + "/" + agent + " has no state change left"

	return beStatus(codes.ResourceExhausted, message)
}

var _ = Describe("The tokens of the secondary limits in the incident service", func() {
	It("keeps the token of a device impact in a node entry, whose first step acts on the node: the third change in 5 "+
		"minutes is refused",
		func(ctx SpecContext) {
			name := uniqueName("node-step")
			createNode(ctx, name)
			cleanupIncident(name)

			send := throughLimits(newService(false))

			Expect(send(ctx, agent, name, gpuRebootFailure("GPU-0"))).To(Succeed())
			Expect(send(ctx, agent, name, resolved(gpuRebootFailure("GPU-0")))).To(Succeed())
			exhausted := "the impact " + name + "/gpu/GPU-0/GpuFellOffBus/" + agent + " has no state change left"
			Expect(send(ctx, agent, name, gpuRebootFailure("GPU-0"))).To(beStatus(codes.ResourceExhausted, exhausted))
		})

	It("gives back the token of a resend, which changes no state", func(ctx SpecContext) {
		name := uniqueName("resends")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(newService(false))

		Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

		for range 3 {
			Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		}

		Expect(send(ctx, agent, name, resolvedReport(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(beExhausted(agent, name, "DeviceFellOffBus"))
	})

	DescribeTable("takes the token of a call that makes the own impact of the caller with the key of that impact "+
		"unresolved or resolved, also when another impact of the entity is unresolved or has no change left: the third "+
		"change in 5 minutes is refused",
		func(
			ctx SpecContext,
			prepareOther func(ctx context.Context, incidentService *IncidentService, send sender, name string),
			unresolves func(name string) []*incidentv1.Incident,
			resolves func(name string) []*incidentv1.Incident,
			key func(name string) string,
		) {
			name := uniqueName("own-key")
			createNode(ctx, name)
			cleanupIncident(name)

			incidentService := newService(false)
			send := throughLimits(incidentService)
			prepareOther(ctx, incidentService, send, name)

			Expect(send(ctx, agent, name, unresolves(name)...)).To(Succeed())
			Expect(send(ctx, agent, name, resolves(name)...)).To(Succeed())
			exhausted := "the impact " + name + "/" + key(name) + "/" + agent + " has no state change left"
			Expect(send(ctx, agent, name, unresolves(name)...)).To(beStatus(codes.ResourceExhausted, exhausted))
		},
		Entry(
			"an impact of a GPU in its device entry, while another GPU has an unresolved impact of the reason",
			func(ctx context.Context, incidentService *IncidentService, _ sender, name string) {
				Expect(report(ctx, incidentService, name, deviceFailure("GpuXidError", "GPU-1"))).To(Succeed())
			},
			func(string) []*incidentv1.Incident {
				return []*incidentv1.Incident{deviceFailure("GpuXidError", "GPU-1", "GPU-0")}
			},
			func(string) []*incidentv1.Incident {
				return []*incidentv1.Incident{
					deviceFailure("GpuXidError", "GPU-1"),
					resolved(deviceFailure("GpuXidError", "GPU-0")),
				}
			},
			func(string) string { return "gpu/GPU-0/GpuXidError" },
		),
		Entry(
			"an impact of the node, while the node has an unresolved impact of another reason",
			func(ctx context.Context, incidentService *IncidentService, _ sender, name string) {
				Expect(report(ctx, incidentService, name, failure(name, "NvLinkDown"))).To(Succeed())
			},
			nodeFailure,
			resolvedGpuXidError,
			nodeKey,
		),
		Entry(
			"an impact of the node, while the node entry has an unresolved copy of the incident controller of the reason",
			func(ctx context.Context, incidentService *IncidentService, _ sender, name string) {
				Expect(report(ctx, incidentService, name, failure(name, "NvLinkDown"))).To(Succeed())
				copyAsController(ctx, name, "GpuXidError", "GPU-0")
			},
			nodeFailure,
			resolvedGpuXidError,
			nodeKey,
		),
		Entry(
			"an impact of the node, after the 2 changes of another reason of the node in 5 minutes",
			func(ctx context.Context, _ *IncidentService, send sender, name string) {
				Expect(send(ctx, agent, name, failure(name, "NvLinkDown"))).To(Succeed())
				Expect(send(ctx, agent, name, resolvedReport(name, "NvLinkDown"))).To(Succeed())
				Expect(send(ctx, agent, name, failure(name, "NvLinkDown"))).To(beExhausted(agent, name, "NvLinkDown"))
			},
			nodeFailure,
			resolvedGpuXidError,
			nodeKey,
		),
		Entry(
			"an impact of the node, after the 2 changes of the same impact that another agent reports in 5 minutes",
			func(ctx context.Context, _ *IncidentService, send sender, name string) {
				Expect(send(ctx, otherAgent, name, failure(name, "GpuXidError"))).To(Succeed())
				Expect(send(ctx, otherAgent, name, resolvedReport(name, "GpuXidError"))).To(Succeed())
				Expect(send(ctx, otherAgent, name, failure(name, "GpuXidError"))).To(
					beExhausted(otherAgent, name, "GpuXidError"),
				)
			},
			nodeFailure,
			resolvedGpuXidError,
			nodeKey,
		),
	)

	It("gives back each token of a call whose write fails", func(ctx SpecContext) {
		name := uniqueName("missing")
		cleanupIncident(name)

		send := throughLimits(newService(false))

		for range 3 {
			Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(beStatus(codes.Unavailable, sharederrors.ErrNoNode.Error()))
		}

		createNode(ctx, name)

		Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, agent, name, resolvedReport(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(beExhausted(agent, name, "DeviceFellOffBus"))
	})
})
