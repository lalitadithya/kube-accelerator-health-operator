package incidentservice

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/testutil"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// counterOf returns the value of a counter of the service.
func counterOf(counter metrics.CounterMetric) float64 {
	GinkgoHelper()

	value, err := testutil.GetCounterMetricValue(counter)
	Expect(err).NotTo(HaveOccurred())

	return value
}

// The specs read the counters before and after their reports: the specs of the suite share the counters.
var _ = Describe("The metrics of the incident service", func() {
	It("count the received incidents by status, the writes of the Incidents by result, and the impact changes",
		func(ctx SpecContext) {
			name := uniqueName("metrics")
			createNode(ctx, name)
			cleanupIncident(name)

			critical, resolved := incidentsReceived.WithLabelValues("CRITICAL"), incidentsReceived.WithLabelValues(
				"RESOLVED")
			created, updated, unchanged, noNode := incidentWrites.WithLabelValues(writeCreated),
				incidentWrites.WithLabelValues(writeUpdated), incidentWrites.WithLabelValues(writeUnchanged),
				incidentWrites.WithLabelValues(writeNoNode)
			before := []float64{counterOf(critical), counterOf(resolved), counterOf(created), counterOf(updated),
				counterOf(unchanged), counterOf(noNode), counterOf(impactChanges)}

			service := newService(false)
			missing := uniqueName("missing")
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, missing, failure(missing, "DeviceFellOffBus"))).
				To(beStatus(codes.Unavailable, "the Node does not exist"))

			Expect([]float64{counterOf(critical), counterOf(resolved), counterOf(created), counterOf(updated),
				counterOf(unchanged), counterOf(noNode), counterOf(impactChanges)}).To(Equal([]float64{
				before[0] + 3, before[1] + 1, before[2] + 1, before[3] + 1, before[4] + 1, before[5] + 1,
				before[6] + 2}))
		})

	It("count an INFO incident by its status, also when it writes no Incident", func(ctx SpecContext) {
		name := uniqueName("metrics-info")
		createNode(ctx, name)
		cleanupIncident(name)

		infos := incidentsReceived.WithLabelValues("INFO")
		before := counterOf(infos)

		Expect(report(ctx, newService(false), name, info(name, "GpuTemperatureHigh"))).To(Succeed())

		Expect(counterOf(infos)).To(Equal(before + 1))
	})
})

// The incident of an unknown status gets the label other, so that the cardinality has a bound.
var _ = Describe("The status label of the received incidents", func() {
	It("is other for a status that the proto does not name", func() {
		other := incidentsReceived.WithLabelValues(statusOther)
		before := counterOf(other)

		countReceived([]*incidentv1.Incident{{Status: incidentv1.IncidentStatus(9)}})

		Expect(counterOf(other)).To(Equal(before + 1))
	})
})
