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

// reports is the flag of the SQLite file of the reports, which is necessary.
const reports = "--sqlite-path=/var/lib/apiserver/incidentreports.db"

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
	It("have the defaults of an aggregated API server with no etcd, no admission and no client of its own", func() {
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
		// The kubelet probes the apiserver with no credentials.
		Expect(recommended.Authorization.AlwaysAllowPaths).To(ContainElements("/livez", "/readyz"))
		Expect(s.GenericServerRunOptions.ShutdownDelayDuration).To(BeZero())
		// The apiserver serves the Incidents only with the flag.
		Expect(s.ServeIncidents).To(BeFalse())
		Expect(parse("--serve-incidents").ServeIncidents).To(BeTrue())
	})

	It("need the SQLite file of the reports", func() {
		s := NewServerRunOptions()
		Expect(s.SQLitePath).To(BeEmpty())
		Expect(s.MongoDBTimeout).To(Equal(10 * time.Second))

		completed := parse(reports)
		Expect(completed.SQLitePath).To(Equal("/var/lib/apiserver/incidentreports.db"))
		Expect(completed.Validate()).To(BeEmpty())

		Expect(parse().Validate()).To(ConsistOf(MatchError(ContainSubstring("--sqlite-path is necessary"))))
	})

	It("turn off DetectCacheInconsistency by default: the storage does not serve a list at an exact past revision",
		func() {
			Expect(utilfeature.DefaultFeatureGate.Enabled(features.DetectCacheInconsistency)).To(BeFalse())
		})

	It("keep the Incidents of --serve-incidents in MongoDB, with a file of the connection string, a database and a "+
		"timeout", func() {
		completed := parse(reports, "--serve-incidents", "--mongodb-uri-file=/var/run/mongodb/uri",
			"--mongodb-database=accelerator-health", "--mongodb-timeout=5s")
		Expect(completed.ServeIncidents).To(BeTrue())
		Expect(completed.MongoDBURIFile).To(Equal("/var/run/mongodb/uri"))
		Expect(completed.MongoDBDatabase).To(Equal("accelerator-health"))
		Expect(completed.MongoDBTimeout).To(Equal(5 * time.Second))
		Expect(completed.Validate()).To(BeEmpty())
	})

	It("reject MongoDB with no file of the connection string, a database name that MongoDB refuses, or no timeout",
		func() {
			Expect(parse(reports, "--serve-incidents").Validate()).To(ConsistOf(
				MatchError(ContainSubstring("--mongodb-uri-file is necessary with --serve-incidents")),
				MatchError(ContainSubstring("--mongodb-database is necessary with --serve-incidents"))))
			Expect(parse(reports, "--serve-incidents", "--mongodb-uri-file=/uri", "--mongodb-database=a.b",
				"--mongodb-timeout=0s").Validate()).To(ConsistOf(
				MatchError(ContainSubstring(`--mongodb-database "a.b" is not a database name of MongoDB`)),
				MatchError(ContainSubstring("--mongodb-timeout must be more than 0"))))

			// A name of 63 bytes is the longest.
			Expect(parse(reports, "--serve-incidents", "--mongodb-uri-file=/uri",
				"--mongodb-database="+strings.Repeat("d", 63)).Validate()).To(BeEmpty())
			Expect(parse(reports, "--serve-incidents", "--mongodb-uri-file=/uri",
				"--mongodb-database="+strings.Repeat("d", 64)).Validate()).To(ConsistOf(
				MatchError(ContainSubstring("is not a database name of MongoDB: it must have at most 63 bytes"))))
		})

	It("accept the flags of the chart, also with the Incidents in MongoDB", func() {
		chart := []string{"--secure-port=10250", "--cert-dir=/tmp", "--shutdown-delay-duration=10s", "--v=2", reports}
		Expect(parse(chart...).Validate()).To(BeEmpty())
		Expect(parse(append(chart, "--serve-incidents", "--mongodb-uri-file=/var/run/apiserver/mongodb/uri",
			"--mongodb-database=accelerator-health", "--mongodb-timeout=10s")...).Validate()).To(BeEmpty())
	})

	It("reject a secure port of 0, and have no flags of priority and fairness, profiling, audit and traces", func() {
		Expect(parse("--secure-port=0", reports).Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--secure-port 0 must be between 1 and 65535"))))

		for _, flag := range []string{"--enable-priority-and-fairness=true", "--profiling=true",
			"--contention-profiling=true", "--debug-socket-path=/tmp/debug.sock", "--audit-log-path=/tmp/audit.log",
			"--tracing-config-file=/tmp/tracing.yaml"} {
			Expect(flagSet(NewServerRunOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring(
				"unknown flag")), flag)
		}
	})
})
