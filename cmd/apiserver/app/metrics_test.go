package app_test

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"k8s.io/client-go/rest"

	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// metricValue returns the sum of the samples of the metric name in body, the text of /metrics. Each sample must have
// each of labels, such as grpc_code="OK". It returns -1 when no sample matches.
func metricValue(body, name string, labels ...string) float64 {
	sum, found := 0.0, false

	for line := range strings.SplitSeq(body, "\n") {
		if !strings.HasPrefix(line, name+"{") && !strings.HasPrefix(line, name+" ") {
			continue
		}

		matches := true

		for _, label := range labels {
			matches = matches && strings.Contains(line, label)
		}

		if !matches {
			continue
		}

		fields := strings.Fields(line)

		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}

		sum, found = sum+value, true
	}

	if !found {
		return -1
	}

	return sum
}

// scrape returns the text of /metrics of the apiserver, as the user of config reads it.
func scrape(ctx context.Context, g Gomega, config *rest.Config) string {
	code, body := tryGet(ctx, config, "/metrics", "")
	g.Expect(code).To(Equal(http.StatusOK), "GET /metrics: %s", body)

	return string(body)
}

// The metrics of a whole apiserver in the MongoDB mode, on /metrics of its secure port. The specs of the suite share
// the registry of the process, so the specs check that each family moves, not exact counts.
var _ = Describe("The metrics of the apiserver", Ordered, func() {
	const incidentsResource = `resource="incidents.api.accelerator-health.node.x-k8s.io"`

	var (
		full   *fullServer
		config *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{MongoDB: replicaSet,
			CountMetricPollPeriod: 100 * time.Millisecond}, "--grpc-primary-rate-limit-enabled=true")
		config = userConfig(full.server, adminUser, "system:masters")

		// The delegated authentication loads the client CA a moment after the start.
		Eventually(ctx, func() int {
			code, _ := tryGet(ctx, config, "/metrics", "")

			return code
		}).Should(Equal(http.StatusOK))
	})

	It("count the gRPC calls with their code, from 0.5 ms, and each refusal with its reason", func(ctx SpecContext) {
		node := newNode(ctx)

		Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())
		Expect(full.reportAs(ctx, "", nodeFailure(node.Name))).To(haveCode(codes.Unauthenticated))
		Expect(full.report(ctx, withReason(nodeFailure(node.Name), "GpuXidError"))).To(Succeed())
		Expect(full.report(ctx, withReason(nodeFailure(node.Name), "NvLinkDown"))).
			To(haveCode(codes.ResourceExhausted))

		body := scrape(ctx, Default, config)

		for _, sample := range [][]string{
			{"grpc_server_handled_total", `grpc_method="Report"`, `grpc_code="OK"`},
			{"grpc_server_handled_total", `grpc_method="Report"`, `grpc_code="Unauthenticated"`},
			{"grpc_server_handled_total", `grpc_method="Report"`, `grpc_code="ResourceExhausted"`},
			{"grpc_server_handling_seconds_bucket", `grpc_method="Report"`, `le="0.0005"`},
			{"accelerator_health_grpc_auth_refusals_total", `reason="token_missing"`},
			{"accelerator_health_grpc_auth_decisions_total", `scope="privileged"`},
			{"accelerator_health_grpc_rate_limit_refusals_total", `limit="primary"`, `tier="critical"`},
			{"accelerator_health_grpc_token_cache_requests_total", `result="hit"`},
			{"accelerator_health_incident_service_incidents_received_total", `status="CRITICAL"`},
			{"accelerator_health_incident_service_incident_writes_total", `result="created"`},
			{"accelerator_health_incident_service_impact_changes_total"},
		} {
			Expect(metricValue(body, sample[0], sample[1:]...)).To(BeNumerically(">=", 1), "%v", sample)
		}

		Expect(metricValue(body, "accelerator_health_grpc_open_connections")).To(BeNumerically(">=", 0))
	})

	// client-go has one registration of its metrics in a process. The apiserver links controller-runtime, whose init
	// also registers. The apiserver must win, so that its registry has the latency of the requests.
	It("have the rest_client metrics of the clients of the apiserver, with their latency", func(ctx SpecContext) {
		body := scrape(ctx, Default, config)

		Expect(metricValue(body, "rest_client_requests_total")).To(BeNumerically(">=", 1))
		Expect(metricValue(body, "rest_client_request_duration_seconds_count")).To(BeNumerically(">=", 1))
	})

	It("have the metrics of the storage in MongoDB: the requests, the lock, the commands, the pool and the stream",
		func(ctx SpecContext) {
			Eventually(func(g Gomega) {
				body := scrape(ctx, g, config)

				for _, sample := range [][]string{
					{"apiserver_storage_objects", incidentsResource},
					{"apiserver_storage_list_duration_seconds_count"},
					{"apiserver_storage_events_received_total"},
					{"accelerator_health_storage_request_duration_seconds_count", `operation="write"`,
						incidentsResource},
					{"accelerator_health_storage_write_lock_wait_seconds_count", `resource="incidents"`},
					{"accelerator_health_storage_revision", `resource="incidents"`},
					{"accelerator_health_mongodb_command_duration_seconds_count", `command="commitTransaction"`},
					{"accelerator_health_storage_watch_lag_known", `resource="incidents"`},
				} {
					g.Expect(metricValue(body, sample[0], sample[1:]...)).To(BeNumerically(">=", 1), "%v", sample)
				}

				g.Expect(metricValue(body, "accelerator_health_mongodb_pool_checked_out_connections")).
					To(BeNumerically(">=", 0))
				g.Expect(metricValue(body, "accelerator_health_storage_watch_lag_seconds", `resource="incidents"`)).
					To(BeNumerically(">=", 0))
			}).Should(Succeed())
		})

	// Each package of the apiserver adds its metrics to the registry of /metrics. The package ruleset registers
	// nothing, because the controller-manager also uses it: the apiserver adds its metrics. A family shows only with a
	// sample, so this spec comes after the reports of the specs above.
	It("serve a family of each part of the apiserver, also the errors of the rule sets of the safeguards",
		func(ctx SpecContext) {
			body := scrape(ctx, Default, config)

			for _, family := range []string{
				"grpc_server_handled_total",
				"accelerator_health_grpc_open_connections",
				"accelerator_health_grpc_auth_decisions_total",
				"accelerator_health_grpc_auth_refusals_total",
				"accelerator_health_grpc_token_cache_requests_total",
				"accelerator_health_grpc_rate_limit_refusals_total",
				"accelerator_health_grpc_rate_limit_buckets",
				"accelerator_health_incident_service_incidents_received_total",
				"accelerator_health_incident_service_incident_writes_total",
				"accelerator_health_incident_service_impact_changes_total",
				"accelerator_health_incident_service_dropped_incidents_total",
				"accelerator_health_incident_service_lost_reports_total",
				"accelerator_health_rule_set_errors_total",
				"rest_client_requests_total",
				"apiserver_storage_objects",
				"accelerator_health_storage_request_duration_seconds_count",
				"accelerator_health_storage_write_lock_wait_seconds_count",
				"accelerator_health_mongodb_command_duration_seconds_count",
			} {
				Expect(metricValue(body, family)).To(BeNumerically(">=", 0), family)
			}

			// Each rule set of the PipelinePolicies starts with no error.
			Expect(metricValue(body, "accelerator_health_rule_set_errors_total",
				`rule_set="apiserver-specs/node-failures"`)).To(BeZero())
		})
})
