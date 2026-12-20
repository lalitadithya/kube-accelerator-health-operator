package controller

import (
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The labels of the metrics of the taints and of the labels of the Nodes.
const (
	// labelKey is the label of the key of a taint or of a Node label.
	labelKey = "key"
	// labelEffect is the label of the effect of a taint.
	labelEffect = "effect"
)

var (
	// cordonsApplied counts the Nodes that a patch of the stage cordoned.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: cordonsApplied
	cordonsApplied = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_cordons_applied_total",
		Help: "The Nodes that a patch of the quarantine stage cordoned.",
	})

	// cordonsRemoved counts the Nodes that a patch of the stage uncordoned.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: cordonsRemoved
	cordonsRemoved = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_cordons_removed_total",
		Help: "The Nodes that a patch of the quarantine stage uncordoned.",
	})

	// taintsApplied counts the taints that a patch of the stage added, by key and effect.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: taintsApplied
	taintsApplied = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_taints_applied_total",
		Help: "The taints that a patch of the quarantine stage added to a Node, by key and effect.",
	}, []string{labelKey, labelEffect})

	// taintsRemoved counts the taints that a patch of the stage removed, by key and effect.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: taintsRemoved
	taintsRemoved = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_taints_removed_total",
		Help: "The taints that a patch of the quarantine stage removed from a Node, by key and effect.",
	}, []string{labelKey, labelEffect})

	// labelsApplied counts the labels that a patch of the stage set, by key.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: labelsApplied
	labelsApplied = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_labels_applied_total",
		Help: "The labels that a patch of the quarantine stage set on a Node, by key.",
	}, []string{labelKey})

	// labelsRemoved counts the labels that a patch of the stage removed, by key.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: labelsRemoved
	labelsRemoved = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_labels_removed_total",
		Help: "The labels that a patch of the quarantine stage removed from a Node, by key.",
	}, []string{labelKey})

	// repairs counts the parts of a quarantine that a repair applied again, by part: cordon, taint or label.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: nodesManuallyUncordoned
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: nodesManuallyUntainted
	repairs = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_repairs_total",
		Help: "The parts of a quarantine that someone removed from a Node, and that the stage applied again, by " +
			"part: cordon, taint or label.",
	}, []string{"part"})
)

// init registers the metrics of the package in the registry of controller-runtime.
func init() {
	metrics.Registry.MustRegister(cordonsApplied, cordonsRemoved, taintsApplied, taintsRemoved, labelsApplied,
		labelsRemoved, repairs)
}

// countNodeChanges counts the changes of the cordon, the taints and the labels of a patch from before to after.
func countNodeChanges(before, after *v1.Node) {
	switch {
	case !before.Spec.Unschedulable && after.Spec.Unschedulable:
		cordonsApplied.Inc()
	case before.Spec.Unschedulable && !after.Spec.Unschedulable:
		cordonsRemoved.Inc()
	}

	countTaints(before.Spec.Taints, after.Spec.Taints, taintsApplied)
	countTaints(after.Spec.Taints, before.Spec.Taints, taintsRemoved)

	for key, value := range after.Labels {
		if previous, ok := before.Labels[key]; !ok || previous != value {
			labelsApplied.WithLabelValues(key).Inc()
		}
	}

	for key := range before.Labels {
		if _, ok := after.Labels[key]; !ok {
			labelsRemoved.WithLabelValues(key).Inc()
		}
	}
}

// countTaints counts each taint of to that from does not have, by key and effect.
func countTaints(from, to []v1.Taint, counter *prometheus.CounterVec) {
	for _, taint := range to {
		found := false

		for _, previous := range from {
			if previous.Key == taint.Key && previous.Effect == taint.Effect && previous.Value == taint.Value {
				found = true

				break
			}
		}

		if !found {
			counter.WithLabelValues(taint.Key, string(taint.Effect)).Inc()
		}
	}
}

// countRepairs counts the parts of a quarantine that a repair applies again: a cordon, a taint or a label.
func countRepairs(missing []string) {
	for _, part := range missing {
		kind, _, _ := strings.Cut(part, " ")
		repairs.WithLabelValues(kind).Inc()
	}
}
