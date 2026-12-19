package incidentservice

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// throughLimits returns a function that sends a batch to s through the interceptor of the secondary limits of the
// design, as the gRPC server does. The interceptor has a fake clock, so no token comes back with time.
func throughLimits(s *IncidentService) func(ctx context.Context, incidents ...*incidentv1.Incident) error {
	interceptor := grpcratelimit.NewSecondaryInterceptor(incidentv1.IncidentServiceV1_Report_FullMethodName,
		RequestImpacts, grpcratelimit.DefaultSecondaryLimits, clocktesting.NewFakePassiveClock(time.Now()))
	info := &grpc.UnaryServerInfo{FullMethod: incidentv1.IncidentServiceV1_Report_FullMethodName}

	return func(ctx context.Context, incidents ...*incidentv1.Incident) error {
		_, err := interceptor(ctx, &incidentv1.Incidents{Version: 1, Incidents: incidents}, info,
			func(ctx context.Context, req any) (any, error) {
				batch, _ := req.(*incidentv1.Incidents)

				return s.Report(ctx, batch)
			})

		return err
	}
}

// beExhausted succeeds for the error ResourceExhausted of the impact of the node.
func beExhausted(node string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(codes.ResourceExhausted)),
		WithTransform(func(err error) string { return status.Convert(err).Message() },
			ContainSubstring("the impact "+node+"/Node/"+node+" has no state change left")),
	)
}

// The interceptor of the secondary limits takes a token for each impact of a batch. The service keeps the token of
// each impact whose state its write changed, and gives back each other token.
var _ = Describe("The tokens of the secondary limits in the incident service", func() {
	It("keeps the token of each impact whose state the write changed: the third change in 5 minutes is refused, "+
		"and writes nothing", func(ctx SpecContext) {
		name := uniqueName("flapping")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(newService(false))

		Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(beExhausted(name))
		Expect(isOpen(&getIncident(ctx, name).Spec, selectorOf(failure(name, "").GetImpact(), name))).To(BeFalse())
	})

	It("gives back the token of a report that changes no state: a resend, and a new reason of an open impact",
		func(ctx SpecContext) {
			name := uniqueName("resends")
			createNode(ctx, name)
			cleanupIncident(name)

			send := throughLimits(newService(false))

			Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(Succeed())

			for range 3 {
				Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(Succeed())
			}

			for _, reason := range []string{"GpuXidError", "NvLinkDown"} {
				Expect(send(ctx, failure(name, reason))).To(Succeed())
			}

			Expect(send(ctx, recovery(name, ""))).To(Succeed())
			Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(beExhausted(name))
		})

	It("gives back each token of a batch whose write fails", func(ctx SpecContext) {
		name := uniqueName("missing")
		cleanupIncident(name)

		send := throughLimits(newService(false))

		for range 3 {
			Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(beUnavailable(ErrNoNode.Error()))
		}

		createNode(ctx, name)

		Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, failure(name, "DeviceFellOffBus"))).To(beExhausted(name))
	})

	// The writes follow the order of the node names. The change of the first node took place, so it keeps its token.
	It("keeps the token of a changed impact of a node before a failed write of a later node", func(ctx SpecContext) {
		written, missing := uniqueName("first"), uniqueName("second")
		createNode(ctx, written)
		cleanupIncident(written)

		send := throughLimits(newService(false))

		Expect(send(ctx, failure(written, "DeviceFellOffBus"), failure(missing, "DeviceFellOffBus"))).
			To(beUnavailable(ErrNoNode.Error()))
		Expect(send(ctx, recovery(written, "DeviceFellOffBus"))).To(Succeed())
		Expect(send(ctx, failure(written, "DeviceFellOffBus"))).To(beExhausted(written))
	})
})
