package incidentservice

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The validation interceptor checks the incidents of a call before Report: Report reads only the caller.
var _ = Describe("The caller of a call", func() {
	DescribeTable("refuses a call with Unauthenticated when its context has no caller with a node, and writes nothing",
		func(ctx SpecContext, caller *grpcauth.Caller) {
			name := uniqueName("no-caller")
			createNode(ctx, name)
			cleanupIncident(name)

			_, err := newService(false).Report(grpcauth.ContextWithCaller(ctx, caller), &incidentv1.Incidents{
				Version: 1, Incidents: []*incidentv1.Incident{failure(name, "DeviceFellOffBus")}})
			Expect(err).To(beStatus(codes.Unauthenticated, "no authorized caller with a node"))
			expectNoIncident(ctx, name)
		},
		Entry("no caller", nil),
		Entry("a caller with no node", &grpcauth.Caller{Identity: grpcauth.Identity{Username: reporter}}),
	)
})
