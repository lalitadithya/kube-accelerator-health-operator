package service

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// sender sends a call of an agent for a node to the incident service through the secondary limits.
type sender func(ctx context.Context, agent, node string, incidents ...*incidentv1.Incident) error

// throughLimits returns a sender to s, with secondary limits of its own.
func throughLimits(s *IncidentService) sender {
	interceptor := grpcratelimit.NewSecondaryInterceptor(s.RequestImpacts, grpcratelimit.DefaultSecondaryLimits,
		clocktesting.NewFakePassiveClock(time.Now()))

	return func(ctx context.Context, agent, node string, incidents ...*incidentv1.Incident) error {
		_, err := interceptor(callerContext(ctx, agent, node), &incidentv1.Incidents{Version: 1,
			Incidents: incidents}, &grpc.UnaryServerInfo{}, func(ctx context.Context, req any) (any, error) {
			call, _ := req.(*incidentv1.Incidents)

			return s.Report(ctx, call)
		})

		return err
	}
}

// beExhausted succeeds for the error ResourceExhausted of the impact of the agent on the node with the reason.
func beExhausted(agent, node, reason string) OmegaMatcher {
	return beStatus(codes.ResourceExhausted, "the impact "+node+"/Node/"+node+"/"+reason+"/"+agent+
		" has no state change left")
}

var _ = Describe("The tokens of the secondary limits in the incident service", func() {
	It("keeps the token of a device fault in a node entry, whose first step acts on the node: the third change in 5 "+
		"minutes is refused", func(ctx SpecContext) {
		name := uniqueName("node-step")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(newService(false))

		Expect(send(ctx, reporter, name, gpuRebootFailure("GPU-0"))).To(Succeed())
		Expect(send(ctx, reporter, name, resolved(gpuRebootFailure("GPU-0")))).To(Succeed())
		Expect(send(ctx, reporter, name, gpuRebootFailure("GPU-0"))).To(beStatus(codes.ResourceExhausted,
			"the impact "+name+"/gpu/GPU-0/GpuFellOffBus/"+reporter+" has no state change left"))
	})

	It("gives back the token of a resend, which changes no state", func(ctx SpecContext) {
		name := uniqueName("resends")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(newService(false))

		Expect(send(ctx, reporter, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

		for range 3 {
			Expect(send(ctx, reporter, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		}

		Expect(send(ctx, reporter, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, reporter, name, failure(name, "DeviceFellOffBus"))).To(
			beExhausted(reporter, name, "DeviceFellOffBus"))
	})

	DescribeTable("takes the token of a call that opens or ends the own impact of the caller with the key of that "+
		"impact, also when another impact of the entity is open or has no change left: the third change in 5 "+
		"minutes is refused",
		func(ctx SpecContext, other func(ctx context.Context, s *IncidentService, send sender, name string),
			fault func(name string) *incidentv1.Incident, key func(name string) string) {
			name := uniqueName("own-key")
			createNode(ctx, name)
			cleanupIncident(name)

			s, err := NewIncidentService(ctx, env.Client, env.Client, false, nil, WithIncidentController(controllerAgent))
			Expect(err).NotTo(HaveOccurred())

			send := throughLimits(s)
			other(ctx, s, send, name)

			Expect(send(ctx, reporter, name, fault(name))).To(Succeed())
			Expect(send(ctx, reporter, name, resolved(fault(name)))).To(Succeed())
			Expect(send(ctx, reporter, name, fault(name))).To(beStatus(codes.ResourceExhausted,
				"the impact "+name+"/"+key(name)+"/"+reporter+" has no state change left"))
		},
		Entry("a fault of a GPU in its device entry, while the node has an open fault of the reason",
			func(ctx context.Context, s *IncidentService, _ sender, name string) {
				Expect(report(ctx, s, name, failure(name, "GpuXidError"))).To(Succeed())
			},
			func(string) *incidentv1.Incident { return deviceFailure("GpuXidError", "GPU-0") },
			func(string) string { return "gpu/GPU-0/GpuXidError" }),
		Entry("a fault of the node, while the node has an open fault of another reason",
			func(ctx context.Context, s *IncidentService, _ sender, name string) {
				Expect(report(ctx, s, name, failure(name, "NvLinkDown"))).To(Succeed())
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" }),
		Entry("a fault of the node, while the node entry has an open copy of the incident controller of the reason",
			func(ctx context.Context, s *IncidentService, _ sender, name string) {
				Expect(report(ctx, s, name, deviceFailure("GpuXidError", "GPU-0"))).To(Succeed())
				copyAsController(ctx, name, "GpuXidError", "GPU-0")
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" }),
		Entry("a fault of the node, after the 2 changes of another reason of the node in 5 minutes",
			func(ctx context.Context, _ *IncidentService, send sender, name string) {
				Expect(send(ctx, reporter, name, failure(name, "NvLinkDown"))).To(Succeed())
				Expect(send(ctx, reporter, name, recovery(name, "NvLinkDown"))).To(Succeed())
				Expect(send(ctx, reporter, name, failure(name, "NvLinkDown"))).To(beExhausted(reporter, name, "NvLinkDown"))
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" }),
		Entry("a fault of the node, after the 2 changes of the same fault that another agent reports in 5 minutes",
			func(ctx context.Context, _ *IncidentService, send sender, name string) {
				Expect(send(ctx, otherAgent, name, failure(name, "GpuXidError"))).To(Succeed())
				Expect(send(ctx, otherAgent, name, recovery(name, "GpuXidError"))).To(Succeed())
				Expect(send(ctx, otherAgent, name, failure(name, "GpuXidError"))).To(
					beExhausted(otherAgent, name, "GpuXidError"))
			},
			func(name string) *incidentv1.Incident { return failure(name, "GpuXidError") },
			func(name string) string { return "Node/" + name + "/GpuXidError" }),
	)

	It("gives back each token of a call whose write fails", func(ctx SpecContext) {
		name := uniqueName("missing")
		cleanupIncident(name)

		send := throughLimits(newService(false))

		for range 3 {
			Expect(send(ctx, reporter, name, failure(name, "DeviceFellOffBus"))).To(beStatus(codes.Unavailable,
				ErrNoNode.Error()))
		}

		createNode(ctx, name)

		Expect(send(ctx, reporter, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, reporter, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, reporter, name, failure(name, "DeviceFellOffBus"))).To(
			beExhausted(reporter, name, "DeviceFellOffBus"))
	})
})
