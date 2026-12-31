package service

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	testingclock "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// sender sends a call of an agent for a node to the incident service through the secondary limits.
type sender func(ctx context.Context, agent, nodeName string, incidents ...*incidentv1.Incident) error

// throughLimits returns a sender to incidentService, with secondary limits of its own.
func throughLimits(incidentService *IncidentService) sender {
	interceptor := grpcratelimit.NewSecondaryInterceptor(
		incidentService.RequestImpacts,
		grpcratelimit.DefaultSecondaryLimits,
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

		Expect(send(ctx, agent, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(beExhausted(agent, name, "DeviceFellOffBus"))
	})

	DescribeTable("takes the token of a call that opens or ends the own impact of the caller with the key of that "+
		"impact, also when another impact of the entity is open or has no change left: the third change in 5 "+
		"minutes is refused",
		func(
			ctx SpecContext,
			prepareOther func(ctx context.Context, incidentService *IncidentService, send sender, name string),
			newIncident func(name string) *incidentv1.Incident,
			key func(name string) string,
		) {
			name := uniqueName("own-key")
			createNode(ctx, name)
			cleanupIncident(name)

			incidentService, err := NewIncidentService(
				ctx,
				env.Client,
				env.Client,
				false,
				nil,
				WithIncidentController(controllerAgent),
			)
			Expect(err).NotTo(HaveOccurred())

			send := throughLimits(incidentService)
			prepareOther(ctx, incidentService, send, name)

			Expect(send(ctx, agent, name, newIncident(name))).To(Succeed())
			Expect(send(ctx, agent, name, resolved(newIncident(name)))).To(Succeed())
			exhausted := "the impact " + name + "/" + key(name) + "/" + agent + " has no state change left"
			Expect(send(ctx, agent, name, newIncident(name))).To(beStatus(codes.ResourceExhausted, exhausted))
		},
		Entry(
			"an impact of a GPU in its device entry, while the node has an open impact of the reason",
			func(ctx context.Context, incidentService *IncidentService, _ sender, name string) {
				Expect(report(ctx, incidentService, name, failure(name, "GpuXidError"))).To(Succeed())
			},
			func(string) *incidentv1.Incident { return deviceFailure("GpuXidError", "GPU-0") },
			func(string) string { return "gpu/GPU-0/GpuXidError" },
		),
		Entry(
			"an impact of the node, while the node has an open impact of another reason",
			func(ctx context.Context, incidentService *IncidentService, _ sender, name string) {
				Expect(report(ctx, incidentService, name, failure(name, "NvLinkDown"))).To(Succeed())
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" },
		),
		Entry(
			"an impact of the node, while the node entry has an open copy of the incident controller of the reason",
			func(ctx context.Context, incidentService *IncidentService, _ sender, name string) {
				Expect(report(ctx, incidentService, name, deviceFailure("GpuXidError", "GPU-0"))).To(Succeed())
				copyAsController(ctx, name, "GpuXidError", "GPU-0")
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" },
		),
		Entry(
			"an impact of the node, after the 2 changes of another reason of the node in 5 minutes",
			func(ctx context.Context, _ *IncidentService, send sender, name string) {
				Expect(send(ctx, agent, name, failure(name, "NvLinkDown"))).To(Succeed())
				Expect(send(ctx, agent, name, recovery(name, "NvLinkDown"))).To(Succeed())
				Expect(send(ctx, agent, name, failure(name, "NvLinkDown"))).To(beExhausted(agent, name, "NvLinkDown"))
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" },
		),
		Entry(
			"an impact of the node, after the 2 changes of the same impact that another agent reports in 5 minutes",
			func(ctx context.Context, _ *IncidentService, send sender, name string) {
				Expect(send(ctx, otherAgent, name, failure(name, "GpuXidError"))).To(Succeed())
				Expect(send(ctx, otherAgent, name, recovery(name, "GpuXidError"))).To(Succeed())
				Expect(send(ctx, otherAgent, name, failure(name, "GpuXidError"))).To(
					beExhausted(otherAgent, name, "GpuXidError"),
				)
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" },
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
		Expect(send(ctx, agent, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, agent, name, failure(name, "DeviceFellOffBus"))).To(beExhausted(agent, name, "DeviceFellOffBus"))
	})
})
