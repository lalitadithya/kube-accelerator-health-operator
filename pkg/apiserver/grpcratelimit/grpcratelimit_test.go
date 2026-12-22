package grpcratelimit

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// request returns the request of a call with one incident of each status.
func request(statuses ...incidentv1.IncidentStatus) *incidentv1.Incidents {
	incidents := &incidentv1.Incidents{}

	for _, incidentStatus := range statuses {
		incidents.Incidents = append(incidents.Incidents, &incidentv1.Incident{Status: incidentStatus})
	}

	return incidents
}

// nodeLocal is the caller of the token of a pod on node-a, with the node of the call that the authorization sets.
var nodeLocal = &grpcauth.Caller{Identity: grpcauth.Identity{Username: "system:serviceaccount:health:check",
	NodeName: "node-a"}, Node: "node-a"}

// beCode succeeds for a gRPC error with the code, and with message in its message.
func beCode(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

// call runs the interceptor for a request of the caller, with a handler that counts its calls.
func call(interceptor grpc.UnaryServerInterceptor, caller *grpcauth.Caller, req any, calls *int) error {
	_, err := interceptor(grpcauth.ContextWithCaller(context.Background(), caller), req,
		&grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
			*calls++

			return nil, nil
		})

	return err
}

// The specs need a fake clock, or the buckets in memory: the specs of the whole apiserver check the refusals.
var _ = Describe("The token buckets of the rate limits", func() {
	It("refuses the third request of a node in a minute with ResourceExhausted, before the handler; the node gets a "+
		"request again in 30 seconds", func() {
		clock := clocktesting.NewFakePassiveClock(time.Now())
		interceptor := NewPrimaryInterceptor(DefaultPrimaryLimits, clock)
		critical := request(incidentv1.IncidentStatus_CRITICAL)
		calls := 0

		Expect(call(interceptor, nodeLocal, critical, &calls)).To(Succeed())
		Expect(call(interceptor, nodeLocal, critical, &calls)).To(Succeed())
		Expect(call(interceptor, nodeLocal, critical, &calls)).To(beCode(codes.ResourceExhausted,
			"the node node-a has no request left: the primary limit is 2 requests a minute with a burst of 2; try "+
				"again in 30s"))
		Expect(calls).To(Equal(2))

		clock.SetTime(clock.Now().Add(30 * time.Second))
		Expect(call(interceptor, nodeLocal, critical, &calls)).To(Succeed())
	})

	It("drops the buckets with no use for the time that fills them", func() {
		b := newBuckets(DefaultSecondaryLimits.limit(), DefaultSecondaryLimits.Changes,
			bucketCount.WithLabelValues("spec", ""))
		start := time.Now()

		_, _, _, ok := b.reserve(start, []string{"node-a/Node/node-a", "node-b/Node/node-b"})
		Expect(ok).To(BeTrue())
		Expect(b.entries).To(HaveLen(2))

		_, _, _, ok = b.reserve(start.Add(5*time.Minute), []string{"node-c/Node/node-c"})
		Expect(ok).To(BeTrue())
		Expect(b.entries).To(HaveLen(1))
	})
})
