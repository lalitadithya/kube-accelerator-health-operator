package testenv

import (
	"context"
	"fmt"
	"time"

	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// reconcileTotal is the metric of controller-runtime that counts the passes of each controller.
const reconcileTotal = "controller_runtime_reconcile_total"

// The times of SettledPasses.
const (
	// settleTime is the time with no new pass after which the passes of a controller have settled.
	settleTime = time.Second
	// settleLimit is the longest wait for the passes of a controller to settle.
	settleLimit = time.Minute
)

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

// SettledPasses waits until the controller name runs no pass for settleTime, and returns its passes.
func SettledPasses(ctx context.Context, name string) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, settleLimit)
	defer cancel()

	settled, err := Passes(name)
	if err != nil {
		return 0, fmt.Errorf("failed to count the passes of %s: %w", name, err)
	}

	for {
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("failed to wait for the passes of %s to settle: %w", name, ctx.Err())
		case <-time.After(settleTime):
		}

		passes, err := Passes(name)
		if err != nil {
			return 0, fmt.Errorf("failed to count the passes of %s: %w", name, err)
		}

		if passes == settled {
			return passes, nil
		}

		settled = passes
	}
}
