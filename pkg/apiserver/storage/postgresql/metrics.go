package postgresql

import (
	"database/sql"
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The reasons of the end of a watch, in the metric of the watch ends of mvcc.
const (
	// endTooOld is a watch from a revision before the kept events, or with a missed event.
	endTooOld = "too_old"

	// endOpenFailed is a LISTEN connection that did not open.
	endOpenFailed = "open_failed"

	// endConnectionLost is a LISTEN connection that ended, or that did not answer a ping.
	endConnectionLost = "connection_lost"

	// endReadFailed is a read of the events that failed.
	endReadFailed = "read_failed"
)

// The tables of a resource, in the metric of the table sizes.
const (
	// tableObjects is the table of the current entries.
	tableObjects = "objects"

	// tableEvents is the table of the events.
	tableEvents = "events"
)

var (
	// retentionFailures counts the deletes of the expired events that failed. The timer tries again.
	retentionFailures = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      "accelerator_health",
			Subsystem:      "postgresql",
			Name:           "retention_failures_total",
			Help:           "The deletes of the expired events of the watches that failed, by resource. The timer tries again.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"resource"},
	)

	// tableSize is the size of the tables of each resource, with their indexes and their TOAST data.
	tableSize = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace:      "accelerator_health",
			Subsystem:      "postgresql",
			Name:           "table_size_bytes",
			Help:           "The size of the tables of each resource with their indexes, by table: objects or events.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"resource", "table"},
	)

	// registerMetricsOnce adds the metrics to the registry once.
	registerMetricsOnce sync.Once
)

// The metrics of the pools of the connections of the clients of the process, which poolCollector reads at each scrape.
var (
	// poolOpenConnections is the description of the open connections of the pools.
	poolOpenConnections = metrics.NewDesc(
		"accelerator_health_postgresql_pool_open_connections",
		"The open connections of the pools of the clients of PostgreSQL, in use or idle.",
		nil,
		nil,
		metrics.ALPHA,
		"",
	)

	// poolInUseConnections is the description of the connections of the pools that an operation uses.
	poolInUseConnections = metrics.NewDesc(
		"accelerator_health_postgresql_pool_in_use_connections",
		"The connections of the pools of the clients of PostgreSQL that an operation uses.",
		nil,
		nil,
		metrics.ALPHA,
		"",
	)

	// poolIdleConnections is the description of the idle connections of the pools.
	poolIdleConnections = metrics.NewDesc(
		"accelerator_health_postgresql_pool_idle_connections",
		"The idle connections of the pools of the clients of PostgreSQL.",
		nil,
		nil,
		metrics.ALPHA,
		"",
	)

	// poolWaits is the description of the waits for a connection of a full pool.
	poolWaits = metrics.NewDesc(
		"accelerator_health_postgresql_pool_waits_total",
		"The waits of the operations for a connection of a full pool of a client of PostgreSQL.",
		nil,
		nil,
		metrics.ALPHA,
		"",
	)

	// poolWaitSeconds is the description of the total time of the waits for a connection of a full pool.
	poolWaitSeconds = metrics.NewDesc(
		"accelerator_health_postgresql_pool_wait_duration_seconds_total",
		"The total time of the waits of the operations for a connection of a full pool of a client of PostgreSQL.",
		nil,
		nil,
		metrics.ALPHA,
		"",
	)
)

var (
	// clientsMu guards clients.
	clientsMu sync.Mutex

	// clients are the open clients of the process, whose pools poolCollector adds up.
	clients = map[*Client]struct{}{}
)

// poolCollector adds up the statistics of the pools of the open clients at each scrape: 0 with no client.
type poolCollector struct {
	metrics.BaseStableCollector
}

var _ metrics.StableCollector = &poolCollector{}

// DescribeWithStability implements metrics.StableCollector.
func (c *poolCollector) DescribeWithStability(descriptions chan<- *metrics.Desc) {
	poolDescriptions := []*metrics.Desc{
		poolOpenConnections,
		poolInUseConnections,
		poolIdleConnections,
		poolWaits,
		poolWaitSeconds,
	}

	for _, description := range poolDescriptions {
		descriptions <- description
	}
}

// CollectWithStability implements metrics.StableCollector.
func (c *poolCollector) CollectWithStability(values chan<- metrics.Metric) {
	var total sql.DBStats

	clientsMu.Lock()

	for client := range clients {
		stats := client.db.Stats()
		total.OpenConnections += stats.OpenConnections
		total.InUse += stats.InUse
		total.Idle += stats.Idle
		total.WaitCount += stats.WaitCount
		total.WaitDuration += stats.WaitDuration
	}

	clientsMu.Unlock()

	poolValues := []metrics.Metric{
		metrics.NewLazyConstMetric(poolOpenConnections, metrics.GaugeValue, float64(total.OpenConnections)),
		metrics.NewLazyConstMetric(poolInUseConnections, metrics.GaugeValue, float64(total.InUse)),
		metrics.NewLazyConstMetric(poolIdleConnections, metrics.GaugeValue, float64(total.Idle)),
		metrics.NewLazyConstMetric(poolWaits, metrics.CounterValue, float64(total.WaitCount)),
		metrics.NewLazyConstMetric(poolWaitSeconds, metrics.CounterValue, total.WaitDuration.Seconds()),
	}

	for _, value := range poolValues {
		values <- value
	}
}

// addClient adds an open client to the pool metrics.
func addClient(client *Client) {
	clientsMu.Lock()
	defer clientsMu.Unlock()

	clients[client] = struct{}{}
}

// removeClient removes a closed client from the pool metrics.
func removeClient(client *Client) {
	clientsMu.Lock()
	defer clientsMu.Unlock()

	delete(clients, client)
}

// RegisterMetrics adds the metrics of the driver, mvcc and groupcommit to the registry of /metrics, once.
func RegisterMetrics() {
	registerMetricsOnce.Do(func() {
		mvcc.RegisterMetrics()
		groupcommit.RegisterMetrics()
		legacyregistry.MustRegister(retentionFailures, tableSize)
		legacyregistry.CustomMustRegister(&poolCollector{})
	})
}

// registerSeries adds the series of the counters of the resource at 0, after RegisterMetrics.
func registerSeries(resource string) {
	mvcc.RegisterWatchEnds(resource, endTooOld, endOpenFailed, endConnectionLost, endReadFailed)
	retentionFailures.WithLabelValues(resource)
}
