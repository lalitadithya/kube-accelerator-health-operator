package grpcratelimit

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/testutil"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// reportMethod is the method of the interceptors in the specs.
const reportMethod = "/incident.IncidentServiceV1/Report"

// keysOf is the ImpactsOf of the specs: the request is the list of its keys, or an error.
func keysOf(_ context.Context, req any) ([]string, error) {
	if err, ok := req.(error); ok {
		return nil, err
	}

	keys, _ := req.([]string)

	return keys, nil
}

// request returns the request of a call with one incident of each status.
func request(statuses ...incidentv1.IncidentStatus) *incidentv1.Incidents {
	incidents := &incidentv1.Incidents{}

	for _, incidentStatus := range statuses {
		incidents.Incidents = append(incidents.Incidents, &incidentv1.Incident{Status: incidentStatus})
	}

	return incidents
}

// counter returns the value of a counter of the package.
func counter(c metrics.CounterMetric) float64 {
	GinkgoHelper()

	value, err := testutil.GetCounterMetricValue(c)
	Expect(err).NotTo(HaveOccurred())

	return value
}

// nodeLocal is the caller of the token of a pod on node-a, with the node of the call that the authorization sets.
var nodeLocal = &grpcauth.Caller{Identity: grpcauth.Identity{Username: "system:serviceaccount:health:check",
	NodeName: "node-a"}, Node: "node-a"}

// privileged returns a caller in the allowlist, with the token of a pod on monitor-node, that reports for the node.
func privileged(node string) *grpcauth.Caller {
	return &grpcauth.Caller{Identity: grpcauth.Identity{Username: "system:serviceaccount:monitoring:switch",
		NodeName: "monitor-node"}, Privileged: true, Node: node}
}

// beCode succeeds for a gRPC error with the code, and with message in its message.
func beCode(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

// call runs the interceptor for a request of the caller, with a handler that counts its calls and runs handle.
func call(interceptor grpc.UnaryServerInterceptor, caller *grpcauth.Caller, req any, calls *int,
	handle func(ctx context.Context)) error {
	ctx := context.Background()
	if caller != nil {
		ctx = grpcauth.ContextWithCaller(ctx, caller)
	}

	_, err := interceptor(ctx, req, &grpc.UnaryServerInfo{FullMethod: reportMethod},
		func(ctx context.Context, _ any) (any, error) {
			*calls++

			if handle != nil {
				handle(ctx)
			}

			return nil, nil
		})

	return err
}

var _ = Describe("The interceptor of the primary limits", func() {
	var (
		clock    *clocktesting.FakePassiveClock
		calls    int
		critical = request(incidentv1.IncidentStatus_CRITICAL)
	)

	BeforeEach(func() {
		clock = clocktesting.NewFakePassiveClock(time.Now())
		calls = 0
	})

	It("refuses the third request of a node in a minute with ResourceExhausted, before the handler; the node gets a "+
		"request again in 30 seconds", func() {
		interceptor := NewPrimaryInterceptor(reportMethod, DefaultPrimaryLimits, clock)

		Expect(call(interceptor, nodeLocal, critical, &calls, nil)).To(Succeed())
		Expect(call(interceptor, nodeLocal, critical, &calls, nil)).To(Succeed())
		Expect(call(interceptor, nodeLocal, critical, &calls, nil)).To(beCode(codes.ResourceExhausted,
			"the node node-a has no request left: the primary limit is 2 requests a minute with a burst of 2; try "+
				"again in 30s"))
		Expect(calls).To(Equal(2))

		clock.SetTime(clock.Now().Add(30 * time.Second))
		Expect(call(interceptor, nodeLocal, critical, &calls, nil)).To(Succeed())
	})

	It("counts a request for the node of the call in the caller: a privileged caller uses the bucket of the node "+
		"that it names, not the one of its token", func() {
		interceptor := NewPrimaryInterceptor(reportMethod, DefaultPrimaryLimits, clock)

		Expect(call(interceptor, privileged("busy"), critical, &calls, nil)).To(Succeed())
		Expect(call(interceptor, privileged("busy"), critical, &calls, nil)).To(Succeed())
		Expect(call(interceptor, privileged("busy"), critical, &calls, nil)).
			To(beCode(codes.ResourceExhausted, "the node busy has no request left"))

		Expect(call(interceptor, privileged("idle"), critical, &calls, nil)).To(Succeed())
		Expect(call(interceptor, privileged("idle"), critical, &calls, nil)).To(Succeed())
		Expect(calls).To(Equal(4))
	})

	It("refuses a request with no caller, or with a caller that has no node, with Unauthenticated, before the "+
		"handler; it lets another method through", func() {
		interceptor := NewPrimaryInterceptor(reportMethod, DefaultPrimaryLimits, clock)
		noNode := &grpcauth.Caller{Identity: nodeLocal.Identity}

		Expect(call(interceptor, nil, critical, &calls, nil)).
			To(beCode(codes.Unauthenticated, "the request has no authorized caller with a node"))
		Expect(call(interceptor, noNode, critical, &calls, nil)).
			To(beCode(codes.Unauthenticated, "the request has no authorized caller with a node"))
		Expect(calls).To(BeZero())

		Expect(interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/other/Method"},
			func(context.Context, any) (any, error) { return "handled", nil })).To(Equal("handled"))
	})

	It("gives the INFO requests of a node a bucket of their own: the fifth INFO request in a minute is refused, and "+
		"the main tier keeps its two requests", func() {
		interceptor := NewPrimaryInterceptor(reportMethod, DefaultPrimaryLimits, clock)
		info := request(incidentv1.IncidentStatus_INFO)

		for range 4 {
			Expect(call(interceptor, nodeLocal, info, &calls, nil)).To(Succeed())
		}

		Expect(call(interceptor, nodeLocal, info, &calls, nil)).To(beCode(codes.ResourceExhausted,
			"the node node-a has no INFO request left: the primary limit is 4 INFO requests a minute with a burst of "+
				"4; try again in 15s"))

		Expect(call(interceptor, nodeLocal, critical, &calls, nil)).To(Succeed())
		Expect(call(interceptor, nodeLocal, critical, &calls, nil)).To(Succeed())
		Expect(call(interceptor, nodeLocal, critical, &calls, nil)).To(beCode(codes.ResourceExhausted,
			"the node node-a has no request left"))
		Expect(calls).To(Equal(6))

		clock.SetTime(clock.Now().Add(15 * time.Second))
		Expect(call(interceptor, nodeLocal, info, &calls, nil)).To(Succeed())
	})

	It("give a call the INFO tier only when each of its incidents has the status INFO", func() {
		Expect(tierOf(nil)).To(Equal(criticalTier))
		Expect(tierOf(request())).To(Equal(criticalTier))
		Expect(tierOf(request(incidentv1.IncidentStatus_INFO))).To(Equal(infoTier))
		Expect(tierOf(request(incidentv1.IncidentStatus_INFO, incidentv1.IncidentStatus_INFO))).To(Equal(infoTier))
		Expect(tierOf(request(incidentv1.IncidentStatus_INFO, incidentv1.IncidentStatus_CRITICAL))).
			To(Equal(criticalTier))
		Expect(tierOf(request(incidentv1.IncidentStatus_INFO, incidentv1.IncidentStatus_RESOLVED))).
			To(Equal(criticalTier))
		Expect(tierOf(request(incidentv1.IncidentStatus_WARNING, incidentv1.IncidentStatus_RESOLVED))).
			To(Equal(criticalTier))
		Expect(tierOf(request(9))).To(Equal(criticalTier))
	})
})

var _ = Describe("The interceptor of the secondary limits", func() {
	var (
		clock *clocktesting.FakePassiveClock
		calls int
	)

	BeforeEach(func() {
		clock = clocktesting.NewFakePassiveClock(time.Now())
		calls = 0
	})

	commit := func(keys ...string) func(ctx context.Context) {
		return func(ctx context.Context) { ReservationsFromContext(ctx).Commit(keys...) }
	}

	It("refuses the third change of an impact in 5 minutes with ResourceExhausted, before the handler", func() {
		interceptor := NewSecondaryInterceptor(reportMethod, keysOf, DefaultSecondaryLimits, clock)
		impact := []string{"node-a/Node/node-a"}

		Expect(call(interceptor, nodeLocal, impact, &calls, commit(impact...))).To(Succeed())
		Expect(call(interceptor, nodeLocal, impact, &calls, commit(impact...))).To(Succeed())
		Expect(call(interceptor, nodeLocal, impact, &calls, commit(impact...))).To(beCode(codes.ResourceExhausted,
			"the impact node-a/Node/node-a has no state change left: the secondary limit is 2 state changes in 5m0s"))
		Expect(calls).To(Equal(2))

		clock.SetTime(clock.Now().Add(150 * time.Second))
		Expect(call(interceptor, nodeLocal, impact, &calls, commit(impact...))).To(Succeed())
	})

	It("takes no token from the other impacts of a refused call", func() {
		interceptor := NewSecondaryInterceptor(reportMethod, keysOf, DefaultSecondaryLimits, clock)

		for range 2 {
			Expect(call(interceptor, nodeLocal, []string{"node-a/Node/node-a"}, &calls,
				commit("node-a/Node/node-a"))).To(Succeed())
		}

		Expect(call(interceptor, nodeLocal, []string{"node-a/gpu/GPU-0", "node-a/Node/node-a"}, &calls,
			commit("node-a/gpu/GPU-0", "node-a/Node/node-a"))).
			To(beCode(codes.ResourceExhausted, "the impact node-a/Node/node-a"))

		for range 2 {
			Expect(call(interceptor, nodeLocal, []string{"node-a/gpu/GPU-0"}, &calls, commit("node-a/gpu/GPU-0"))).
				To(Succeed())
		}
	})

	It("gives ImpactsOf the context of the call, with the caller that the authorization put in it", func() {
		var impactsCaller *grpcauth.Caller

		impactsOf := func(ctx context.Context, _ any) ([]string, error) {
			impactsCaller = grpcauth.CallerFromContext(ctx)

			return []string{"node-a/Node/node-a"}, nil
		}

		interceptor := NewSecondaryInterceptor(reportMethod, impactsOf, DefaultSecondaryLimits, clock)

		Expect(call(interceptor, nodeLocal, request(incidentv1.IncidentStatus_CRITICAL), &calls, nil)).To(Succeed())
		Expect(impactsCaller).To(BeIdenticalTo(nodeLocal))
		Expect(calls).To(Equal(1))
	})

	It("returns the error of ImpactsOf as it is, before the handler: an Unimplemented call stays Unimplemented",
		func() {
			interceptor := NewSecondaryInterceptor(reportMethod, keysOf, DefaultSecondaryLimits, clock)
			unimplemented := status.Error(codes.Unimplemented, "the scope NODE_GROUP is not implemented")

			Expect(call(interceptor, nodeLocal, unimplemented, &calls, nil)).To(BeIdenticalTo(unimplemented))
			Expect(calls).To(BeZero())
		})

	It("gives back the token of an impact that the handler does not commit, also with no settle of the handler",
		func() {
			interceptor := NewSecondaryInterceptor(reportMethod, keysOf, DefaultSecondaryLimits, clock)
			impact := []string{"node-a/Node/node-a"}

			for range 5 {
				Expect(call(interceptor, nodeLocal, impact, &calls, func(ctx context.Context) {
					clock.SetTime(clock.Now().Add(time.Millisecond))
					ReservationsFromContext(ctx).Settle()
				})).To(Succeed())
			}

			for range 5 {
				Expect(call(interceptor, nodeLocal, impact, &calls, nil)).To(Succeed())
			}

			for range 2 {
				Expect(call(interceptor, nodeLocal, impact, &calls, commit(impact...))).To(Succeed())
			}

			Expect(call(interceptor, nodeLocal, impact, &calls, nil)).To(beCode(codes.ResourceExhausted, "node-a"))
		})

	It("does nothing for a nil Reservations, and finds none in a context with none", func() {
		var reservations *Reservations

		reservations.Commit("node-a/Node/node-a")
		reservations.Settle()
		Expect(ReservationsFromContext(context.Background())).To(BeNil())
	})

	It("drops the buckets with no use for the time that fills them, and gives their number to the gauge", func() {
		RegisterMetrics()

		size := bucketCount.WithLabelValues("spec", "")
		b := newBuckets(DefaultSecondaryLimits.limit(), DefaultSecondaryLimits.Changes, size)
		start := time.Now()

		_, _, _, ok := b.reserve(start, []string{"node-a/Node/node-a", "node-b/Node/node-b"})
		Expect(ok).To(BeTrue())
		Expect(b.entries).To(HaveLen(2))
		Expect(testutil.GetGaugeMetricValue(size)).To(Equal(2.0))

		_, _, _, ok = b.reserve(start.Add(5*time.Minute), []string{"node-c/Node/node-c"})
		Expect(ok).To(BeTrue())
		Expect(b.entries).To(HaveLen(1))
		Expect(testutil.GetGaugeMetricValue(size)).To(Equal(1.0))
	})

	It("count the refusals of each limit and tier", func() {
		RegisterMetrics()

		primary := NewPrimaryInterceptor(reportMethod, DefaultPrimaryLimits, clock)
		secondary := NewSecondaryInterceptor(reportMethod, keysOf, DefaultSecondaryLimits, clock)
		critical, info, impact := refusals.WithLabelValues(limitPrimary, "critical"),
			refusals.WithLabelValues(limitPrimary, "info"), refusals.WithLabelValues(limitSecondary, "")
		before := []float64{counter(critical), counter(info), counter(impact)}

		for range 3 {
			_ = call(primary, nodeLocal, request(incidentv1.IncidentStatus_CRITICAL), &calls, nil)
		}

		for range 5 {
			_ = call(primary, nodeLocal, request(incidentv1.IncidentStatus_INFO), &calls, nil)
		}

		for range 3 {
			_ = call(secondary, nodeLocal, []string{"node-a/Node/node-a"}, &calls, commit("node-a/Node/node-a"))
		}

		Expect([]float64{counter(critical), counter(info), counter(impact)}).To(Equal([]float64{before[0] + 1,
			before[1] + 1, before[2] + 1}))
	})
})
