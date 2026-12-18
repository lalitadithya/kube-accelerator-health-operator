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

// The flags that the specs need for valid options: the SQLite file of the reports, and the plaintext of the gRPC
// API, as in the chart with one replica. The gRPC API needs a certificate, or this flag. The flags of MongoDB are as
// in the chart.
const (
	reports   = "--sqlite-path=/var/lib/apiserver/incidentreports.db"
	plaintext = "--grpc-tls-insecure-development-mode"
	uriFile   = "--mongodb-uri-file=/var/run/apiserver/mongodb/uri"
	database  = "--mongodb-database=accelerator-health"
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
		// The apiserver serves the Incidents only with the flag.
		Expect(s.ServeIncidents).To(BeFalse())
		Expect(parse("--serve-incidents").ServeIncidents).To(BeTrue())
		// The gRPC API of the incident service, with the defaults of the deployment platform connector of NVSentinel,
		// and the history.
		Expect(s.GRPC.BindPort).To(Equal(50051))
		Expect(s.GRPC.InsecureDevelopmentMode).To(BeFalse())
		Expect(s.GRPC.MaxConnectionAge).To(Equal(10 * time.Minute))
		Expect(s.KubeAPIQPS).To(BeEquivalentTo(20))
		Expect(s.KubeAPIBurst).To(Equal(30))
		Expect(s.HistoryEnabled).To(BeTrue())
		Expect(s.History).To(And(HaveField("QueueSize", 1000), HaveField("Workers", 4),
			HaveField("Timeout", 10*time.Second), HaveField("CacheSize", 4096)))
	})

	It("keep the reports in exactly one storage: the SQLite file of --sqlite-path, or else MongoDB", func() {
		s := NewServerRunOptions()
		Expect(s.SQLitePath).To(BeEmpty())
		Expect(s.MongoDBTimeout).To(Equal(10 * time.Second))

		completed := parse(reports, plaintext)
		Expect(completed.SQLitePath).To(Equal("/var/lib/apiserver/incidentreports.db"))
		Expect(completed.Validate()).To(BeEmpty())

		// The reports in MongoDB, with the Incidents in the CRD or in MongoDB.
		Expect(parse(plaintext, uriFile, database).Validate()).To(BeEmpty())
		Expect(parse(plaintext, "--serve-incidents", uriFile, database).Validate()).To(BeEmpty())

		// The reports in SQLite, and the Incidents in MongoDB.
		Expect(parse(reports, plaintext, "--serve-incidents", uriFile, database).Validate()).To(BeEmpty())

		Expect(parse(plaintext).Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"the IncidentReports need a storage: --sqlite-path for a SQLite file, or else --mongodb-uri-file and " +
				"--mongodb-database for MongoDB"))))
		Expect(parse(reports, plaintext, uriFile, database).Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"the IncidentReports need exactly one storage, but --sqlite-path and the MongoDB flags are both set"))))
		Expect(parse(plaintext, database).Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"--mongodb-uri-file is necessary for the IncidentReports with no --sqlite-path"))))
	})

	It("turn off DetectCacheInconsistency by default: the storage does not serve a list at an exact past revision",
		func() {
			Expect(utilfeature.DefaultFeatureGate.Enabled(features.DetectCacheInconsistency)).To(BeFalse())
		})

	It("keep the Incidents of --serve-incidents in MongoDB, with a file of the connection string, a database and a "+
		"timeout", func() {
		completed := parse(reports, plaintext, "--serve-incidents", "--mongodb-uri-file=/var/run/mongodb/uri",
			"--mongodb-database=accelerator-health", "--mongodb-timeout=5s")
		Expect(completed.ServeIncidents).To(BeTrue())
		Expect(completed.MongoDBURIFile).To(Equal("/var/run/mongodb/uri"))
		Expect(completed.MongoDBDatabase).To(Equal("accelerator-health"))
		Expect(completed.MongoDBTimeout).To(Equal(5 * time.Second))
		Expect(completed.Validate()).To(BeEmpty())
	})

	It("reject MongoDB with no file of the connection string, a database name that MongoDB refuses, or no timeout",
		func() {
			Expect(parse(reports, plaintext, "--serve-incidents").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--mongodb-uri-file is necessary with --serve-incidents")),
				MatchError(ContainSubstring("--mongodb-database is necessary with --serve-incidents"))))
			Expect(parse(reports, plaintext, "--serve-incidents", "--mongodb-uri-file=/uri", "--mongodb-database=a.b",
				"--mongodb-timeout=0s").Validate()).To(ConsistOf(
				MatchError(ContainSubstring(`--mongodb-database "a.b" is not a database name of MongoDB`)),
				MatchError(ContainSubstring("--mongodb-timeout must be more than 0"))))

			// A name of 63 bytes is the longest.
			Expect(parse(reports, plaintext, "--serve-incidents", "--mongodb-uri-file=/uri",
				"--mongodb-database="+strings.Repeat("d", 63)).Validate()).To(BeEmpty())
			Expect(parse(reports, plaintext, "--serve-incidents", "--mongodb-uri-file=/uri",
				"--mongodb-database="+strings.Repeat("d", 64)).Validate()).To(ConsistOf(
				MatchError(ContainSubstring("is not a database name of MongoDB: it must have at most 63 bytes"))))
		})

	It("accept the flags of the chart: one replica, with the Incidents in the CRD or in MongoDB, and more replicas",
		func() {
			chart := []string{"--secure-port=10250", "--cert-dir=/tmp", "--shutdown-delay-duration=10s", "--v=2",
				"--grpc-port=50051", plaintext, "--history-enabled=true", "--history-queue-size=1000",
				"--history-workers=4", "--history-timeout=10s", "--history-cache-size=4096"}
			mongoDB := []string{"--serve-incidents", uriFile, database, "--mongodb-timeout=10s"}

			Expect(parse(append(chart, reports)...).Validate()).To(BeEmpty())
			Expect(parse(append(append(chart, reports), mongoDB...)...).Validate()).To(BeEmpty())
			Expect(parse(append(chart, mongoDB...)...).Validate()).To(BeEmpty())
		})

	It("reject a secure port of 0, and have no flags of priority and fairness, profiling, audit and traces", func() {
		Expect(parse("--secure-port=0", reports, plaintext).Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--secure-port 0 must be between 1 and 65535"))))

		for _, flag := range []string{"--enable-priority-and-fairness=true", "--profiling=true",
			"--contention-profiling=true", "--debug-socket-path=/tmp/debug.sock", "--audit-log-path=/tmp/audit.log",
			"--tracing-config-file=/tmp/tracing.yaml"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}
	})

	It("need a certificate of the gRPC API, unless it serves plaintext in development", func() {
		Expect(parse(reports).Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"--grpc-tls-cert-file is required unless --grpc-tls-insecure-development-mode is set"))))
	})

	It("reject the options of the gRPC API, of the client and of the history out of range, and have no flags of the "+
		"controllers and of the client of the history", func() {
		Expect(parse(reports, plaintext, "--grpc-port=0", "--kube-api-qps=0", "--history-workers=0",
			"--history-queue-size=0", "--history-timeout=0s", "--history-cache-size=0").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--grpc-port 0 must be between 1 and 65535")),
			MatchError(ContainSubstring("--kube-api-qps must be positive")),
			MatchError(ContainSubstring("--history-workers must be positive")),
			MatchError(ContainSubstring("--history-queue-size must be positive")),
			MatchError(ContainSubstring("--history-timeout must be positive")),
			MatchError(ContainSubstring("--history-cache-size must be positive"))))

		// The controllers run in the controller-manager, and the history writes in process.
		for _, flag := range []string{"--incident-ttl=1h", "--leader-elect=true", "--history-qps=10",
			"--history-burst=20", "--incidents-from-apiserver=true"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}
	})
})
