package incidentservice

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

var _ = Describe("The impacts of a call for the secondary limits", func() {
	It("are the keys of the devices and of the node, with the node of the context, in order and with no repeat",
		func(ctx SpecContext) {
			nic := &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "nic",
				Identifier: &incidentv1.Impact_Name{Name: "mlx5_0"}}

			keys, err := newService(false).RequestImpacts(callerContext(ctx, reporter, "node-1"),
				&incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{
					{Reason: "GpuXidError", Status: incidentv1.IncidentStatus_CRITICAL,
						Impact: []*incidentv1.Impact{deviceImpact("GPU-0"), nodeImpact("node-1")},
						RemediationLadder: []*incidentv1.RemediationStep{
							{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
						}},
					{Reason: "PcieLinkDown", Status: incidentv1.IncidentStatus_RESOLVED,
						Impact: []*incidentv1.Impact{nic, deviceImpact("GPU-0")}},
				}})
			Expect(err).NotTo(HaveOccurred())
			Expect(keys).To(HaveExactElements("node-1/gpu/GPU-0", "node-1/Node/node-1", "node-1/nic/mlx5_0"))
		})

	It("skip the INFO and the dry-run incidents, which change no state", func(ctx SpecContext) {
		information := failure("node-1", "GpuTemperatureHigh")
		information.Status = incidentv1.IncidentStatus_INFO
		test := deviceFailure("GpuXidError", "GPU-0")
		test.DryRun = true

		keys, err := newService(false).RequestImpacts(callerContext(ctx, reporter, "node-1"),
			&incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{information, test}})
		Expect(err).NotTo(HaveOccurred())
		Expect(keys).To(BeEmpty())
	})

	It("are Unauthenticated for a call with no caller node", func(ctx SpecContext) {
		keys, err := newService(false).RequestImpacts(grpcauth.ContextWithCaller(ctx,
			&grpcauth.Caller{Identity: grpcauth.Identity{Username: reporter}}),
			&incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{failure("node-1", "DeviceFellOffBus")}})
		Expect(err).To(beStatus(codes.Unauthenticated, ""))
		Expect(keys).To(BeEmpty())
	})
})
