package stage

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"k8s.io/apimachinery/pkg/api/meta"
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

// histogramOf returns the number and the sum of the observations of a histogram.
func histogramOf(observer prometheus.Observer) (uint64, float64) {
	GinkgoHelper()

	metric := &dto.Metric{}
	Expect(observer.(prometheus.Metric).Write(metric)).To(Succeed())

	return metric.GetHistogram().GetSampleCount(), metric.GetHistogram().GetSampleSum()
}

// The specs read the metrics before and after their records: the specs of the suite share the metrics.
var _ = Describe("The metrics of the records of the stages", func() {
	It("count the transitions of a condition, with the start delay at the start of a stage, and the duration at its "+
		"end", func(ctx context.Context) {
		name := "metrics-" + utilrand.String(6)
		incident := createIncident(ctx, name)

		quarantinedTrue := stageTransitions.WithLabelValues(quarantineStage, v1alpha1.ConditionQuarantined, "True",
			v1alpha1.ReasonSucceeded)
		drainSucceeded := stageTransitions.WithLabelValues(drainStage, v1alpha1.ConditionDrained, "True",
			v1alpha1.ReasonSucceeded)
		before := []float64{testutil.ToFloat64(quarantinedTrue), testutil.ToFloat64(drainSucceeded)}
		quarantineDelays := sampleCount(stageStartDelay.WithLabelValues(quarantineStage))
		drainDurations := sampleCount(stageDuration.WithLabelValues(drainStage, v1alpha1.ReasonSucceeded))

		_, err := Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}}, quarantined(incident))
		Expect(err).NotTo(HaveOccurred())

		recorded := getIncident(ctx, name)
		_, err = Record(ctx, env.Client, recorded, quarantineStage, &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}}, quarantined(recorded))
		Expect(err).NotTo(HaveOccurred())

		drain := &v1alpha1.DrainStatus{Plan: &v1alpha1.DrainPlan{}}
		_, err = Record(ctx, env.Client, getIncident(ctx, name), drainStage, &v1alpha1.IncidentStatus{Drain: drain},
			v1alpha1.StageCondition(recorded, v1alpha1.ConditionDrained, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "Draining"))
		Expect(err).NotTo(HaveOccurred())

		_, err = Record(ctx, env.Client, getIncident(ctx, name), drainStage, &v1alpha1.IncidentStatus{Drain: drain},
			v1alpha1.StageCondition(recorded, v1alpha1.ConditionDrained, metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded, "Drained"))
		Expect(err).NotTo(HaveOccurred())

		Expect([]float64{testutil.ToFloat64(quarantinedTrue), testutil.ToFloat64(drainSucceeded)}).To(
			Equal([]float64{before[0] + 1, before[1] + 1}))
		Expect(sampleCount(stageStartDelay.WithLabelValues(quarantineStage))).To(Equal(quarantineDelays + 1))
		Expect(sampleCount(stageDuration.WithLabelValues(drainStage, v1alpha1.ReasonSucceeded))).
			To(Equal(drainDurations + 1))
	})

	It("observe the start delay of the quarantine from the creation of the Incident, only at its first quarantine",
		func(ctx context.Context) {
			incident := createIncident(ctx, "first-quarantine-"+utilrand.String(6))
			delays := stageStartDelay.WithLabelValues(quarantineStage)
			count, sum := histogramOf(delays)

			start := time.Now()
			_, err := Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{
				Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}}, quarantined(incident))
			Expect(err).NotTo(HaveOccurred())

			end := time.Now()
			firstCount, firstSum := histogramOf(delays)
			created := incident.CreationTimestamp.Time
			Expect(firstCount).To(Equal(count + 1))
			Expect(firstSum - sum).To(BeNumerically("~", start.Sub(created).Seconds(), end.Sub(start).Seconds()+0.001))

			released := getIncident(ctx, incident.Name)
			_, err = Record(ctx, env.Client, released, quarantineStage, &v1alpha1.IncidentStatus{},
				v1alpha1.StageCondition(released, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
					v1alpha1.ReasonUnquarantined, "Released"))
			Expect(err).NotTo(HaveOccurred())

			again := getIncident(ctx, incident.Name)
			_, err = Record(ctx, env.Client, again, quarantineStage, &v1alpha1.IncidentStatus{
				Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}}, quarantined(again))
			Expect(err).NotTo(HaveOccurred())
			Expect(meta.FindStatusCondition(getIncident(ctx, incident.Name).Status.Conditions,
				v1alpha1.ConditionQuarantined)).To(HaveField("Status", metav1.ConditionTrue))

			lastCount, _ := histogramOf(delays)
			Expect(lastCount).To(Equal(firstCount), "a quarantine after a release has no start delay")
		})
})

// gathered returns the value of each sample of collector, by the name of its metric and its labels in order.
func gathered(collector prometheus.Collector) map[string]float64 {
	GinkgoHelper()

	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(collector)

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

	return values
}

var _ = Describe("The collector of the state of the Incidents", func() {
	It("counts the conditions and the open failures of the Incidents, with the age of the oldest from its creation",
		func(ctx context.Context) {
			const (
				quarantinedKey  = "accelerator_health_incidents,condition=Quarantined,reason=Succeeded,status=True"
				nodeFailedKey   = "accelerator_health_incident_open_failures,type=NodeFailed"
				deviceFailedKey = "accelerator_health_incident_open_failures,type=DeviceFailed"
				ageKey          = "accelerator_health_incident_open_failure_oldest_age_seconds,type=NodeFailed"
			)

			collector := &incidentCollector{reader: env.Client, now: func() time.Time {
				return time.Now().Add(time.Hour)
			}}
			before := gathered(collector)

			name := "collector-" + utilrand.String(6)
			incident := createIncident(ctx, name)
			incident.Spec.Incidents = append(incident.Spec.Incidents,
				resolved(failure(v1alpha1.IncidentTypeDeviceFailed, "", deviceFault("gpu-0", xidReason))))
			Expect(env.Client.Update(ctx, incident)).To(Succeed())

			_, err := Record(ctx, env.Client, getIncident(ctx, name), quarantineStage, &v1alpha1.IncidentStatus{
				Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}}, quarantined(incident))
			Expect(err).NotTo(HaveOccurred())

			after := gathered(collector)
			Expect(after).To(HaveKeyWithValue(quarantinedKey, before[quarantinedKey]+1))
			Expect(after).To(HaveKeyWithValue(nodeFailedKey, before[nodeFailedKey]+1))
			Expect(after[deviceFailedKey]).To(Equal(before[deviceFailedKey]), "a failure with no open impact")
			Expect(after).To(HaveKeyWithValue(ageKey, BeNumerically(">=", time.Hour.Seconds())))
		})
})
