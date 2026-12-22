package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	// nodeWrites counts the Node patches of the stage that add or lift parts of a quarantine.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: CordonsApplied
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: CordonsRemoved
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TaintsApplied
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TaintsRemoved
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: LabelsApplied
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: LabelsRemoved
	nodeWrites = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_node_writes_total",
		Help: "The Node patches of the quarantine stage that add or lift parts of a quarantine.",
	})

	// repairs counts the passes that applied a quarantine again after someone removed a part of it from the Node.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TotalNodesManuallyUncordoned
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TotalNodesManuallyUntainted
	repairs = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_quarantine_repairs_total",
		Help: "The passes of the quarantine stage that applied a quarantine again after someone removed a part of " +
			"it from a Node.",
	})
)

// init registers the metrics of the package in the registry of controller-runtime.
func init() {
	metrics.Registry.MustRegister(nodeWrites, repairs)
}
