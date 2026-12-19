package ttl

// This file is the metrics of the TTL controller, on /metrics of the TTL pods: the deletions of the Incidents by rule,
// and the collector of the state of the Incidents, which the leader serves.

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// deletions counts the Incidents that the controller deleted, by rule: node_gone, node_replaced, released or expired.
// NVSentinel: janitor/pkg/metrics/metrics.go: ttlDeletions
var deletions = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "accelerator_health_ttl_incident_deletions_total",
	Help: "The Incidents that the TTL controller deleted, by rule: node_gone, node_replaced, released or expired.",
}, []string{"rule"})

// ruleLabels are the labels of the rules in the metric deletions.
var ruleLabels = map[rule]string{nodeGone: "node_gone", nodeReplaced: "node_replaced", released: "released",
	expired: "expired"}

func init() {
	metrics.Registry.MustRegister(deletions)
}

// serveStateMetrics adds to mgr a runnable that serves the collector of the state of the Incidents of the cache while
// the replica leads. Thus only one replica exports the counts.
func serveStateMetrics(mgr ctrl.Manager) error {
	collector := stage.NewIncidentCollector(mgr.GetCache())

	return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		if err := metrics.Registry.Register(collector); err != nil {
			return err
		}

		<-ctx.Done()
		metrics.Registry.Unregister(collector)

		return nil
	}))
}
