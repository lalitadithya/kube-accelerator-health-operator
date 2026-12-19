package options

import (
	"context"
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

// parse returns the options of the apiserver after the flags in args, completed.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	s := NewServerRunOptions()
	Expect(flagSet(s).Parse(args)).To(Succeed())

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
		// The callers send a token of this audience. The rate limits are the limits of the design.
		Expect(s.TokenAudiences).To(Equal([]string{DefaultTokenAudience}))
		Expect(s.PrivilegedServiceAccounts).To(BeEmpty())
		Expect(s.RequestLimits).To(Equal(grpcratelimit.RequestLimits{RequestsPerMinute: 2, Burst: 2}))
		Expect(s.StateLimits).To(Equal(grpcratelimit.StateLimits{Changes: 2, Window: 5 * time.Minute}))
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

	It("turn off DetectCacheInconsistency by default: the storage does not serve a list at an exact past revision",
		func() {
			Expect(utilfeature.DefaultFeatureGate.Enabled(features.DetectCacheInconsistency)).To(BeFalse())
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
			"--grpc-port=50051", "--grpc-token-audiences=" + DefaultTokenAudience,
			"--grpc-privileged-service-accounts=monitoring:switch-monitor,kube-accelerator-health-operator:e2e",
			"--grpc-requests-per-node-per-minute=2", "--grpc-request-burst-per-node=2",
			"--grpc-state-changes-per-impact=2", "--grpc-state-change-window=5m", "--history-enabled=true"}

		Expect(parse(chart...).Validate()).To(BeEmpty())
		Expect(parse(append(chart, uriFile, database, "--mongodb-timeout=10s")...).Validate()).To(BeEmpty())
	})

	It("reject a secure port of 0, and have no flags of priority and fairness, profiling, audit and traces", func() {
		Expect(parse("--secure-port=0").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--secure-port 0 must be between 1 and 65535"))))

		for _, flag := range []string{"--enable-priority-and-fairness=true", "--profiling=true",
			"--contention-profiling=true", "--debug-socket-path=/tmp/debug.sock", "--audit-log-path=/tmp/audit.log",
			"--tracing-config-file=/tmp/tracing.yaml"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}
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
		Expect(parse("--grpc-token-audiences=", "--grpc-privileged-service-accounts=switch-monitor",
			"--grpc-token-cache-size=0").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-token-audiences [] must have at least one audience")),
			MatchError(ContainSubstring(`the privileged service account "switch-monitor" must be <namespace>:<name>`)),
			MatchError(ContainSubstring("--grpc-token-cache-size must be positive"))))

		Expect(parse("--grpc-privileged-service-accounts=Monitoring:switch-monitor").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("is not the username of a service account"))))

		Expect(parse("--grpc-requests-per-node-per-minute=0", "--grpc-request-burst-per-node=0",
			"--grpc-state-changes-per-impact=0", "--grpc-state-change-window=0s").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-requests-per-node-per-minute must be positive")),
			MatchError(ContainSubstring("--grpc-request-burst-per-node must be positive")),
			MatchError(ContainSubstring("--grpc-state-changes-per-impact must be positive")),
			MatchError(ContainSubstring("--grpc-state-change-window must be positive"))))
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
