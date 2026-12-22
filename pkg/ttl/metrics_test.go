package ttl

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The names of the gauges of the controller.
const (
	// drainStartName is the name of the gauge of the start of a drain that runs.
	drainStartName = "accelerator_health_incident_drain_start_time_seconds"
	// openFailureStartName is the name of the gauge of the creation of an Incident with an open failure.
	openFailureStartName = "accelerator_health_incident_open_failure_start_time_seconds"
)

// gaugeOf returns the value of the gauge named name for the node in the metrics of the controller, or nil.
func gaugeOf(name, node string) *float64 {
	GinkgoHelper()

	families, err := metrics.Registry.Gather()
	Expect(err).NotTo(HaveOccurred())

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == labelNode && label.GetValue() == node {
					value := metric.GetGauge().GetValue()

					return &value
				}
			}
		}
	}

	return nil
}

// recordDrained records the condition Drained of the Incident named name with the reason, as the drainer does.
func recordDrained(ctx SpecContext, name, reason string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, "drainer", &v1alpha1.IncidentStatus{},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, metav1.ConditionTrue, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

var _ = Describe("The gauges of the TTL controller", func() {
	It("sets the gauges of a node while its drain runs and while it has an open failure, and deletes them after",
		func(ctx SpecContext) {
			name := uniqueName("gauges")
			node := createNode(ctx, name)
			incident := createIncident(ctx, name, node.UID, openFailure(name))
			started := time.Now().Add(-time.Hour).Truncate(time.Second)
			recordAt(ctx, name, "drainer", v1alpha1.ConditionDrained, started)
			r := newReconciler(cached, clockAt(ctx, name, 0))

			pass(ctx, r, name)
			Expect(gaugeOf(drainStartName, name)).To(HaveValue(BeEquivalentTo(started.Unix())))
			Expect(gaugeOf(openFailureStartName, name)).To(HaveValue(BeEquivalentTo(incident.CreationTimestamp.Unix())))

			recordDrained(ctx, name, v1alpha1.ReasonSucceeded)
			setFailures(ctx, name, resolvedFailure(name))
			pass(ctx, r, name)
			Expect(gaugeOf(drainStartName, name)).To(BeNil())
			Expect(gaugeOf(openFailureStartName, name)).To(BeNil())

			setFailures(ctx, name, openFailure(name))
			pass(ctx, r, name)
			Expect(gaugeOf(openFailureStartName, name)).NotTo(BeNil())

			Expect(env.Client.Delete(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}})).
				To(Succeed())
			Eventually(func() bool { return gone(ctx, name) }).Should(BeTrue())
			pass(ctx, r, name)
			Expect(gaugeOf(openFailureStartName, name)).To(BeNil())
		})
})
