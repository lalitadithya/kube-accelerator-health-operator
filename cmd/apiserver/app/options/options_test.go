package options

import (
	"context"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
)

// TestOptions runs the specs of the options of the apiserver. They need no API server.
func TestOptions(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Options Suite")
}

// parse returns the options of the apiserver after the flags in args, completed.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	s := NewServerRunOptions()
	fs := pflag.NewFlagSet("apiserver", pflag.ContinueOnError)

	for _, f := range s.Flags().FlagSets {
		fs.AddFlagSet(f)
	}

	Expect(fs.Parse(args)).To(Succeed())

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
		Expect(recommended.Features.EnablePriorityAndFairness).To(BeFalse())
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

	It("accept the defaults, and the flags of the chart", func() {
		Expect(parse().Validate()).To(BeEmpty())
		Expect(parse("--secure-port=10250", "--cert-dir=/tmp", "--shutdown-delay-duration=10s", "--v=2").Validate()).
			To(BeEmpty())
	})

	It("reject priority and fairness, and a secure port of 0", func() {
		Expect(parse("--enable-priority-and-fairness=true", "--secure-port=0").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--enable-priority-and-fairness must be false")),
			MatchError(ContainSubstring("--secure-port 0 must be between 1 and 65535"))))
	})
})
