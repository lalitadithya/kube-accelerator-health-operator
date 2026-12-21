package incidentservice

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// throughLimits returns a function that sends a call of the reporter for a node to s through the secondary limits.
func throughLimits(s *IncidentService) func(ctx context.Context, node string, incidents ...*incidentv1.Incident) error {
	interceptor := grpcratelimit.NewSecondaryInterceptor(incidentv1.IncidentServiceV1_Report_FullMethodName,
		s.RequestImpacts, grpcratelimit.DefaultSecondaryLimits, clocktesting.NewFakePassiveClock(time.Now()))
	info := &grpc.UnaryServerInfo{FullMethod: incidentv1.IncidentServiceV1_Report_FullMethodName}

	return func(ctx context.Context, node string, incidents ...*incidentv1.Incident) error {
		_, err := interceptor(callerContext(ctx, reporter, node), &incidentv1.Incidents{Version: 1,
			Incidents: incidents}, info, func(ctx context.Context, req any) (any, error) {
			call, _ := req.(*incidentv1.Incidents)

			return s.Report(ctx, call)
		})

		return err
	}
}

// beExhausted succeeds for the error ResourceExhausted of the impact of the node.
func beExhausted(node string) OmegaMatcher {
	return beStatus(codes.ResourceExhausted, "the impact "+node+"/Node/"+node+" has no state change left")
}

var _ = Describe("The tokens of the secondary limits in the incident service", func() {
	It("keeps the token of each impact whose state the write changed: the third change in 5 minutes is refused, "+
		"and writes nothing", func(ctx SpecContext) {
		name := uniqueName("flapping")
		createNode(ctx, name)
		cleanupIncident(name)

		service := newService(false)
		send := throughLimits(service)

		Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(beExhausted(name))
		Expect(service.isOpen(&getIncident(ctx, name).Spec, v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode,
			Match: name})).To(BeFalse())
	})

	It("keeps the token of a device fault in a node entry, whose first step acts on the node: the third change in 5 "+
		"minutes is refused", func(ctx SpecContext) {
		name := uniqueName("node-step")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(newService(false))

		Expect(send(ctx, name, gpuRebootFailure("GPU-0"))).To(Succeed())
		Expect(send(ctx, name, resolved(gpuRebootFailure("GPU-0")))).To(Succeed())
		Expect(send(ctx, name, gpuRebootFailure("GPU-0"))).To(beStatus(codes.ResourceExhausted,
			"the impact "+name+"/gpu/GPU-0 has no state change left"))
	})

	It("gives back the token of a report that changes no state: a resend, and a new reason of an open impact",
		func(ctx SpecContext) {
			name := uniqueName("resends")
			createNode(ctx, name)
			cleanupIncident(name)

			send := throughLimits(newService(false))

			Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			for range 3 {
				Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			}

			for _, reason := range []string{"GpuXidError", "NvLinkDown"} {
				Expect(send(ctx, name, failure(name, reason))).To(Succeed())
			}

			Expect(send(ctx, name, recovery(name, "DeviceFellOffBus"), recovery(name, "GpuXidError"),
				recovery(name, "NvLinkDown"))).To(Succeed())
			Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(beExhausted(name))
		})

	It("gives back each token of a call whose write fails", func(ctx SpecContext) {
		name := uniqueName("missing")
		cleanupIncident(name)

		send := throughLimits(newService(false))

		for range 3 {
			Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(beStatus(codes.Unavailable,
				ErrNoNode.Error()))
		}

		createNode(ctx, name)

		Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, name, failure(name, "DeviceFellOffBus"))).To(beExhausted(name))
	})
})
