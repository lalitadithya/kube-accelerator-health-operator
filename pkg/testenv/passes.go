package testenv

import (
	"fmt"

	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// reconcileTotal is the metric of controller-runtime that counts the passes of each controller.
const reconcileTotal = "controller_runtime_reconcile_total"

// Passes returns the passes of the controller name in this process, from the metrics of controller-runtime.
func Passes(name string) (float64, error) {
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		return 0, fmt.Errorf("failed to gather the metrics of controller-runtime: %w", err)
	}

	var total float64

	for _, family := range families {
		if family.GetName() != reconcileTotal {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				ofController := label.GetName() == "controller" && label.GetValue() == name
				if ofController {
					total += metric.GetCounter().GetValue()
				}
			}
		}
	}

	return total, nil
}
