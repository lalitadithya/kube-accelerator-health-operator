package stage

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// sampleCount returns the number of the observations of a histogram.
func sampleCount(observer prometheus.Observer) uint64 {
	GinkgoHelper()

	metric := &dto.Metric{}
	Expect(observer.(prometheus.Metric).Write(metric)).To(Succeed())

	return metric.GetHistogram().GetSampleCount()
}

// The specs read the metrics before and after their records: the specs of the suite share the metrics.
var _ = Describe("The metrics of the records of the stages", func() {
	It("count the transitions of a condition, with the start delay at the start of a stage, the duration at its "+
		"end, and the rule set of a new decision", func(ctx context.Context) {
		name := "metrics-" + utilrand.String(6)
		incident := createIncident(ctx, name)

		// The failure opened a minute ago.
		opened := metav1.NewTime(time.Now().Add(-time.Minute))
		incident.Spec.Incidents[0].LastTransitionTime = &opened

		quarantinedTrue := stageTransitions.WithLabelValues(quarantineStage, v1alpha1.ConditionQuarantined, "True",
			v1alpha1.ReasonSucceeded)
		drainSucceeded := stageTransitions.WithLabelValues(drainStage, v1alpha1.ConditionDrained, "True",
			v1alpha1.ReasonSucceeded)
		ruleSet := ruleSetMatches.WithLabelValues(drainStage, "policy/drain")
		before := []float64{testutil.ToFloat64(quarantinedTrue), testutil.ToFloat64(drainSucceeded),
			testutil.ToFloat64(ruleSet)}
		quarantineDelays := sampleCount(stageStartDelay.WithLabelValues(quarantineStage))
		drainDurations := sampleCount(stageDuration.WithLabelValues(drainStage, v1alpha1.ReasonSucceeded))

		_, err := Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}}, quarantined(incident))
		Expect(err).NotTo(HaveOccurred())

		// The same condition again is no transition.
		recorded := getIncident(ctx, name)
		_, err = Record(ctx, env.Client, recorded, quarantineStage, &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}}, quarantined(recorded))
		Expect(err).NotTo(HaveOccurred())

		started := metav1.NewTime(time.Now().Add(-time.Second))
		drain := &v1alpha1.DrainStatus{RuleSet: "policy/drain", StartTime: &started}
		_, err = Record(ctx, env.Client, getIncident(ctx, name), drainStage, &v1alpha1.IncidentStatus{Drain: drain},
			v1alpha1.StageCondition(recorded, v1alpha1.ConditionDrained, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "Draining"))
		Expect(err).NotTo(HaveOccurred())

		_, err = Record(ctx, env.Client, getIncident(ctx, name), drainStage, &v1alpha1.IncidentStatus{Drain: drain},
			v1alpha1.StageCondition(recorded, v1alpha1.ConditionDrained, metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded, "Drained"))
		Expect(err).NotTo(HaveOccurred())

		Expect([]float64{testutil.ToFloat64(quarantinedTrue), testutil.ToFloat64(drainSucceeded),
			testutil.ToFloat64(ruleSet)}).To(Equal([]float64{before[0] + 1, before[1] + 1, before[2] + 1}))
		Expect(sampleCount(stageStartDelay.WithLabelValues(quarantineStage))).To(Equal(quarantineDelays + 1))
		Expect(sampleCount(stageDuration.WithLabelValues(drainStage, v1alpha1.ReasonSucceeded))).
			To(Equal(drainDurations + 1))
	})
})

var _ = Describe("The collector of the state of the Incidents", func() {
	It("counts the conditions and the open failures of the Incidents, with the age of the oldest", func(
		ctx context.Context) {
		name := "collector-" + utilrand.String(6)
		incident := createIncident(ctx, name)

		opened := metav1.NewTime(time.Now().Add(-time.Hour))
		incident.Spec.Incidents[0].LastTransitionTime = &opened
		Expect(env.Client.Update(ctx, incident)).To(Succeed())

		_, err := Record(ctx, env.Client, getIncident(ctx, name), quarantineStage, &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}}, quarantined(incident))
		Expect(err).NotTo(HaveOccurred())

		registry := prometheus.NewPedanticRegistry()
		registry.MustRegister(NewIncidentCollector(env.Client))

		families, err := registry.Gather()
		Expect(err).NotTo(HaveOccurred())

		values := map[string]float64{}

		for _, family := range families {
			for _, metric := range family.GetMetric() {
				key := family.GetName()
				for _, label := range metric.GetLabel() {
					key += "," + label.GetName() + "=" + label.GetValue()
				}

				values[key] = metric.GetGauge().GetValue()
			}
		}

		Expect(values).To(HaveKeyWithValue("accelerator_health_incidents,condition=Quarantined,reason=Succeeded,"+
			"status=True", BeNumerically(">=", 1)))
		Expect(values).To(HaveKeyWithValue("accelerator_health_incident_open_failures,type=NodeFailed",
			BeNumerically(">=", 1)))
		Expect(values).To(HaveKeyWithValue("accelerator_health_incident_open_failure_oldest_age_seconds,"+
			"type=NodeFailed", BeNumerically(">=", time.Hour.Seconds())))
	})
})
