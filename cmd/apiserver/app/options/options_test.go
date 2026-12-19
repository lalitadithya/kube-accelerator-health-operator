package options

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
	"k8s.io/apiserver/pkg/features"
	utilfeature "k8s.io/apiserver/pkg/util/feature"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

// TestOptions runs the specs of the options of the apiserver. They need no API server.
func TestOptions(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Options Suite")
}

// flagSet returns the flags of s in one flag set.
func flagSet(s *ServerRunOptions) *pflag.FlagSet {
	fs := pflag.NewFlagSet("apiserver", pflag.ContinueOnError)

	for _, f := range s.Flags().FlagSets {
		fs.AddFlagSet(f)
	}

	return fs
}

// The flags of the MongoDB mode, as in the chart.
const (
	uriFile  = "--mongodb-uri-file=/var/run/apiserver/mongodb/uri"
	database = "--mongodb-database=accelerator-health"
)

// parse returns the options of the apiserver after the flags in args, completed. The specs run outside a pod, so
// parse sets the namespace of the circuit breakers first, as a flag does: a flag of args can set another one.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	s := NewServerRunOptions()
	Expect(flagSet(s).Parse(append([]string{"--circuit-breaker-namespace=breakers"}, args...))).To(Succeed())

	completed, err := s.Complete(context.Background())
	Expect(err).NotTo(HaveOccurred())

	return completed
}

var _ = Describe("The options of the apiserver", func() {
	It("have the defaults of an aggregated API server with no etcd, no admission and no informers", func() {
		s := NewServerRunOptions()
		recommended := s.RecommendedOptions

		Expect(recommended.Etcd).To(BeNil())
		Expect(recommended.Admission).To(BeNil())
		Expect(recommended.CoreAPI).To(BeNil())
		Expect(recommended.EgressSelector).To(BeNil())
		// The aggregator of the kube-apiserver audits and traces each request.
		Expect(recommended.Audit).To(BeNil())
		Expect(recommended.Traces).To(BeNil())
		Expect(recommended.Features.EnablePriorityAndFairness).To(BeFalse())
		Expect(recommended.Features.EnableProfiling).To(BeFalse())
		Expect(recommended.Features.EnableContentionProfiling).To(BeFalse())
		Expect(recommended.SecureServing.BindPort).To(Equal(10250))
		Expect(recommended.SecureServing.Required).To(BeTrue())
		// The aggregator of the kube-apiserver sends many requests over one HTTP/2 connection.
		Expect(recommended.SecureServing.HTTP2MaxStreamsPerConnection).To(Equal(1000))
		// The kubelet probes the apiserver with no credentials, and the kube-apiserver calls a webhook with none.
		Expect(recommended.Authorization.AlwaysAllowPaths).To(ContainElements("/livez", "/readyz", preflight.Path))
		Expect(s.GenericServerRunOptions.ShutdownDelayDuration).To(BeZero())
		// The CRD mode, unless --mongodb-uri-file selects the MongoDB mode.
		Expect(s.MongoDB()).To(BeFalse())
		Expect(parse(uriFile, database).MongoDB()).To(BeTrue())
		// The gRPC API of the incident service, with the defaults of the deployment platform connector of NVSentinel.
		// The history is off.
		Expect(s.GRPC.BindPort).To(Equal(50051))
		Expect(s.GRPC.MaxConnectionAge).To(Equal(10 * time.Minute))
		// The callers send a token of this audience. The client of the TokenReviews has the limits of the central
		// platform connector of NVSentinel. The rate limits are on, with the limits of the design.
		Expect(s.TokenAudience).To(Equal(DefaultTokenAudience))
		Expect(s.PrivilegedServiceAccounts).To(BeEmpty())
		Expect(s.TokenReviewQPS).To(BeEquivalentTo(1000))
		Expect(s.TokenReviewBurst).To(Equal(2000))
		Expect(s.PrimaryLimits).To(Equal(grpcratelimit.PrimaryLimits{Enabled: true, PerMinute: 2, Burst: 2,
			InfoPerMinute: 4, InfoBurst: 4}))
		Expect(s.SecondaryLimits).To(Equal(grpcratelimit.SecondaryLimits{Enabled: true, Changes: 2,
			Window: 5 * time.Minute}))
		Expect(s.KubeAPIQPS).To(BeEquivalentTo(20))
		Expect(s.KubeAPIBurst).To(Equal(30))
		Expect(s.HistoryEnabled).To(BeFalse())
		Expect(parse("--history-enabled").HistoryEnabled).To(BeTrue())
	})

	It("need no storage in the CRD mode, and refuse a flag of MongoDB with no file of the connection string",
		func() {
			s := NewServerRunOptions()
			Expect(s.MongoDBURIFile).To(BeEmpty())
			Expect(s.MongoDBTimeout).To(Equal(10 * time.Second))

			Expect(parse().Validate()).To(BeEmpty())
			Expect(parse(uriFile, database).Validate()).To(BeEmpty())
			Expect(parse(database).Validate()).To(ConsistOf(MatchError(ContainSubstring(
				"--mongodb-database needs --mongodb-uri-file: with no file, the apiserver keeps nothing in MongoDB"))))

			// The flag of SQLite, and --serve-incidents, are gone: --mongodb-uri-file selects the mode.
			for _, flag := range []string{"--sqlite-path=/var/lib/apiserver/incidentreports.db", "--serve-incidents"} {
				Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
					"unknown flag")), flag)
			}
		})

	It("turn on DetectCacheInconsistency by default, and let --feature-gates turn it off", func() {
		Expect(utilfeature.DefaultFeatureGate.Enabled(features.DetectCacheInconsistency)).To(BeTrue())

		// --feature-gates sets the values of the gate as Set does. A copy keeps the gate of the process as it is.
		gate := utilfeature.DefaultMutableFeatureGate.DeepCopy()
		Expect(gate.Set("DetectCacheInconsistency=false")).To(Succeed())
		Expect(gate.Enabled(features.DetectCacheInconsistency)).To(BeFalse())
	})

	It("keep the Incidents and the reports of the MongoDB mode in MongoDB, with a file of the connection string, a "+
		"database and a timeout", func() {
		completed := parse("--mongodb-uri-file=/var/run/mongodb/uri",
			"--mongodb-database=accelerator-health", "--mongodb-timeout=5s")
		Expect(completed.MongoDB()).To(BeTrue())
		Expect(completed.MongoDBURIFile).To(Equal("/var/run/mongodb/uri"))
		Expect(completed.MongoDBDatabase).To(Equal("accelerator-health"))
		Expect(completed.MongoDBTimeout).To(Equal(5 * time.Second))
		Expect(completed.Validate()).To(BeEmpty())
	})

	It("reject the MongoDB mode with no database, a database name that MongoDB refuses, or no timeout", func() {
		Expect(parse("--mongodb-uri-file=/uri").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--mongodb-database is necessary with --mongodb-uri-file"))))
		Expect(parse("--mongodb-uri-file=/uri", "--mongodb-database=a.b",
			"--mongodb-timeout=0s").Validate()).To(ConsistOf(
			MatchError(ContainSubstring(`--mongodb-database "a.b" is not a database name of MongoDB`)),
			MatchError(ContainSubstring("--mongodb-timeout must be more than 0"))))

		// A name of 63 bytes is the longest.
		Expect(parse("--mongodb-uri-file=/uri", "--mongodb-database="+strings.Repeat("d", 63)).
			Validate()).To(BeEmpty())
		Expect(parse("--mongodb-uri-file=/uri", "--mongodb-database="+strings.Repeat("d", 64)).
			Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"is not a database name of MongoDB: it must have at most 63 bytes"))))
	})

	It("accept the flags of the chart in both modes", func() {
		chart := []string{"--secure-port=10250", "--tls-cert-file=/var/run/apiserver/tls/tls.crt",
			"--tls-private-key-file=/var/run/apiserver/tls/tls.key", "--shutdown-delay-duration=10s", "--v=2",
			"--grpc-port=50051", "--grpc-token-audience=" + DefaultTokenAudience,
			"--grpc-privileged-service-accounts=monitoring:switch-monitor,kube-accelerator-health-operator:e2e",
			"--grpc-token-review-qps=1000", "--grpc-token-review-burst=2000",
			"--grpc-primary-rate-limit-enabled=true", "--grpc-primary-rate-limit-per-minute=2",
			"--grpc-primary-rate-limit-burst=2", "--grpc-primary-rate-limit-info-per-minute=4",
			"--grpc-primary-rate-limit-info-burst=4", "--grpc-secondary-rate-limit-enabled=true",
			"--grpc-secondary-rate-limit-changes=2", "--grpc-secondary-rate-limit-window=5m", "--history-enabled=true",
			"--circuit-breaker-namespace=kube-accelerator-health-operator"}

		Expect(parse(chart...).Validate()).To(BeEmpty())
		Expect(parse(append(chart, uriFile, database, "--mongodb-timeout=10s")...).Validate()).To(BeEmpty())
	})

	It("reject a secure port of 0, and have no flags of priority and fairness, profiling and audit", func() {
		Expect(parse("--secure-port=0").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--secure-port 0 must be between 1 and 65535"))))

		for _, flag := range []string{"--enable-priority-and-fairness=true", "--profiling=true",
			"--contention-profiling=true", "--debug-socket-path=/tmp/debug.sock", "--audit-log-path=/tmp/audit.log"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}
	})

	// The tracing of the apiserver is its own: the generic server only records the spans of its traces.
	It("read the file of --tracing-config-file when they complete, and refuse a file that they cannot read",
		func() {
			Expect(parse().Tracing).To(BeNil())

			path := filepath.Join(GinkgoT().TempDir(), "tracing.yaml")
			Expect(os.WriteFile(path, []byte("apiVersion: apiserver.config.k8s.io/v1\nkind: TracingConfiguration\n"+
				"endpoint: collector:4317\nsamplingRatePerMillion: 100\n"), 0o600)).To(Succeed())
			Expect(parse("--tracing-config-file=" + path).Tracing).To(And(
				HaveField("Endpoint", HaveValue(Equal("collector:4317"))),
				HaveField("SamplingRatePerMillion", HaveValue(BeEquivalentTo(100)))))

			s := NewServerRunOptions()
			Expect(flagSet(s).Parse([]string{"--tracing-config-file=" + path + ".missing"})).To(Succeed())

			_, err := s.Complete(context.Background())
			Expect(err).To(MatchError(ContainSubstring("failed to read the tracing configuration")))
		})

	// The gRPC API serves the certificate and the TLS settings of the secure port. Thus it has no TLS flags of its own,
	// and no plaintext.
	It("have no TLS flags of the gRPC API, and no plaintext mode", func() {
		for _, flag := range []string{"--grpc-tls-insecure-development-mode", "--grpc-tls-cert-file=/tls.crt",
			"--grpc-tls-private-key-file=/tls.key", "--grpc-tls-cipher-suites=TLS_AES_128_GCM_SHA256",
			"--grpc-tls-min-version=VersionTLS13"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}
	})

	It("reject no audience, a privileged service account that is not <namespace>:<name>, and limits that are not "+
		"positive", func() {
		Expect(parse("--grpc-token-audience=", "--grpc-privileged-service-accounts=switch-monitor",
			"--grpc-token-cache-size=0", "--grpc-token-review-qps=0", "--grpc-token-review-burst=0").Validate()).
			To(ConsistOf(
				MatchError(ContainSubstring("--grpc-token-audience must not be empty")),
				MatchError(ContainSubstring(`the privileged service account "switch-monitor" must be `+
					"<namespace>:<name>")),
				MatchError(ContainSubstring("--grpc-token-cache-size must be positive")),
				MatchError(ContainSubstring("--grpc-token-review-qps must be positive")),
				MatchError(ContainSubstring("--grpc-token-review-burst must be positive"))))

		Expect(parse("--grpc-privileged-service-accounts=Monitoring:switch-monitor").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("is not the username of a service account"))))

		// The values of a limit that is off must be valid too.
		Expect(parse("--grpc-primary-rate-limit-enabled=false", "--grpc-primary-rate-limit-per-minute=0",
			"--grpc-primary-rate-limit-burst=0", "--grpc-primary-rate-limit-info-per-minute=0",
			"--grpc-primary-rate-limit-info-burst=0", "--grpc-secondary-rate-limit-changes=0",
			"--grpc-secondary-rate-limit-window=0s").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-primary-rate-limit-per-minute must be positive")),
			MatchError(ContainSubstring("--grpc-primary-rate-limit-burst must be positive")),
			MatchError(ContainSubstring("--grpc-primary-rate-limit-info-per-minute must be positive")),
			MatchError(ContainSubstring("--grpc-primary-rate-limit-info-burst must be positive")),
			MatchError(ContainSubstring("--grpc-secondary-rate-limit-changes must be positive")),
			MatchError(ContainSubstring("--grpc-secondary-rate-limit-window must be positive"))))

		// The flags of the names before the primary and the secondary limits, and of a list of audiences, are gone.
		for _, flag := range []string{"--grpc-token-audiences=a", "--grpc-requests-per-node-per-minute=2",
			"--grpc-request-burst-per-node=2", "--grpc-state-changes-per-impact=2", "--grpc-state-change-window=5m"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}

		off := parse("--grpc-primary-rate-limit-enabled=false", "--grpc-secondary-rate-limit-enabled=false")
		Expect(off.PrimaryLimits.Enabled).To(BeFalse())
		Expect(off.SecondaryLimits.Enabled).To(BeFalse())
		Expect(off.Validate()).To(BeEmpty())
	})

	// In a pod, Complete reads the namespace of the pod. The specs run outside a pod.
	It("need the namespace of the circuit breakers outside a pod", func() {
		Expect(parse().CircuitBreakerNamespace).To(Equal("breakers"))
		Expect(parse("--circuit-breaker-namespace=").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--circuit-breaker-namespace is necessary outside a pod"))))
	})

	It("reject the options of the gRPC API and of the client out of range, and have no flags of the controllers and "+
		"of the queue of the history", func() {
		Expect(parse("--grpc-port=0", "--kube-api-qps=0").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-port 0 must be between 1 and 65535")),
			MatchError(ContainSubstring("--kube-api-qps must be positive"))))

		// The controllers run in the controller-manager, and the incident service creates the reports in its requests.
		for _, flag := range []string{"--incident-ttl=1h", "--leader-elect=true", "--history-qps=10",
			"--history-burst=20", "--incidents-from-apiserver=true", "--history-queue-size=10",
			"--history-workers=4", "--history-timeout=10s", "--history-cache-size=4096"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}
	})
})
