package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
)

// The kinds of the parts of a quarantine, in the label part of the metric partChanges.
const (
	// partCordon is the cordon.
	partCordon = "cordon"
	// partTaint is a taint.
	partTaint = "taint"
	// partLabel is a label.
	partLabel = "label"
)

// The directions of a change of a part, in the label direction of the metric partChanges.
const (
	// directionApplied is a part that a patch added to the Node.
	directionApplied = "applied"
	// directionRemoved is a part that a patch lifted from the Node.
	directionRemoved = "removed"
)

var (
	// partChanges counts the parts of a quarantine that the Node patches of the stage added or lifted.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: CordonsApplied
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: CordonsRemoved
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TaintsApplied
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TaintsRemoved
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: LabelsApplied
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: LabelsRemoved
	partChanges = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_quarantine_part_changes_total",
			Help: "The parts of a quarantine that the Node patches of the quarantine stage changed, by part (cordon, " +
				"taint or label) and direction (applied or removed).",
		},
		[]string{"part", "direction"},
	)

	// repairs counts the passes that applied a quarantine again after someone removed a part of it from the Node.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TotalNodesManuallyUncordoned
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TotalNodesManuallyUntainted
	repairs = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_repairs_total",
		Help: "The passes of the quarantine stage that applied a quarantine again after someone removed a part of " +
			"it from a Node.",
	})
)

// init registers the metrics of the package in the registry of controller-runtime, with each part and direction at 0.
func init() {
	metrics.Registry.MustRegister(partChanges, repairs)

	for _, part := range []string{partCordon, partTaint, partLabel} {
		partChanges.WithLabelValues(part, directionApplied)
		partChanges.WithLabelValues(part, directionRemoved)
	}
}

// countParts counts the parts of a quarantine that a Node patch changed in direction.
func countParts(direction string, parts nodequarantine.Parts) {
	partChanges.WithLabelValues(partTaint, direction).Add(float64(len(parts.Taints)))
	partChanges.WithLabelValues(partLabel, direction).Add(float64(len(parts.Labels)))

	if parts.Cordon {
		partChanges.WithLabelValues(partCordon, direction).Inc()
	}
}
