package grpcratelimit

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	testingclock "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// newCall returns a call with one incident of each status.
func newCall(statuses ...incidentv1.IncidentStatus) *incidentv1.Incidents {
	call := &incidentv1.Incidents{}

	for _, incidentStatus := range statuses {
		call.Incidents = append(call.Incidents, &incidentv1.Incident{Status: incidentStatus})
	}

	return call
}

// nodeLocal is the caller of the token of a pod on node-a, with the node of the call that the authorization sets.
var nodeLocal = &grpcauth.Caller{
	Identity: grpcauth.Identity{
		Username: "system:serviceaccount:health:check",
		NodeName: "node-a",
	},
	Node: "node-a",
}

// beCode succeeds for a gRPC error with the code, and with message in its message.
func beCode(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

// runInterceptor runs the interceptor for a request of the caller, with a handler that counts its calls.
func runInterceptor(
	interceptor grpc.UnaryServerInterceptor,
	caller *grpcauth.Caller,
	req any,
	handlerCalls *int,
) error {
	ctx := grpcauth.ContextWithCaller(context.Background(), caller)
	countingHandler := func(context.Context, any) (any, error) {
		*handlerCalls++

		return nil, nil
	}

	_, err := interceptor(ctx, req, &grpc.UnaryServerInfo{}, countingHandler)

	return err
}

// The specs need a fake clock, or the buckets in memory: the specs of the whole apiserver check the refusals.
var _ = Describe("The token buckets of the rate limits", func() {
	It("refuses the third request of a node in a minute with ResourceExhausted, before the handler; the node gets a "+
		"request again in 30 seconds",
		func() {
			fakeClock := testingclock.NewFakePassiveClock(time.Now())
			interceptor := NewPrimaryInterceptor(DefaultPrimaryLimits, fakeClock)
			critical := newCall(incidentv1.IncidentStatus_CRITICAL)
			handlerCalls := 0

			Expect(runInterceptor(interceptor, nodeLocal, critical, &handlerCalls)).To(Succeed())
			Expect(runInterceptor(interceptor, nodeLocal, critical, &handlerCalls)).To(Succeed())
			Expect(runInterceptor(interceptor, nodeLocal, critical, &handlerCalls)).To(beCode(
				codes.ResourceExhausted,
				"the node node-a has no request left: the primary limit is 2 requests a minute with a burst of 2",
			))
			Expect(handlerCalls).To(Equal(2))

			fakeClock.SetTime(fakeClock.Now().Add(30 * time.Second))
			Expect(runInterceptor(interceptor, nodeLocal, critical, &handlerCalls)).To(Succeed())
		})

	It("drops the buckets with no use for the time that fills them", func() {
		impactBuckets := newBuckets(
			DefaultSecondaryLimits.limit(),
			DefaultSecondaryLimits.Changes,
			bucketCount.WithLabelValues("spec", ""),
		)
		start := time.Now()

		_, _, ok := impactBuckets.reserve(start, []string{"node-a/Node/node-a", "node-b/Node/node-b"})
		Expect(ok).To(BeTrue())
		Expect(impactBuckets.keyBuckets).To(HaveLen(2))

		_, _, ok = impactBuckets.reserve(start.Add(5*time.Minute), []string{"node-c/Node/node-c"})
		Expect(ok).To(BeTrue())
		Expect(impactBuckets.keyBuckets).To(HaveLen(1))
	})
})
