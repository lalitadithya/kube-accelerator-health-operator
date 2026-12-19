package options

import (
	"context"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"
)

// flagSet returns the flags of o in one flag set, as the command adds them.
func flagSet(o *Options) *pflag.FlagSet {
	fs := pflag.NewFlagSet("controller-manager", pflag.ContinueOnError)

	for _, f := range o.Flags().FlagSets {
		fs.AddFlagSet(f)
	}

	return fs
}

// lease is the flag of the namespace of the lease, which a pod sets, and the specs set outside a pod.
const lease = "--leader-elect-resource-namespace=kube-accelerator-health-operator"

// parse returns the options of the controller-manager after the flags in args, completed.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	o := NewOptions()
	Expect(flagSet(o).Parse(args)).To(Succeed())

	completed, err := o.Complete(context.Background())
	Expect(err).NotTo(HaveOccurred())

	return completed
}

// chartFlags returns the flags of the chart for the controller, with the flags of the controller.
func chartFlags(controller string, own ...string) []string {
	return append([]string{"--controller=" + controller, "--metrics-bind-address=:8443",
		"--health-probe-bind-address=:8081", lease, "--v=2", "--logging-format=json", "--concurrent-reconciles=1"},
		own...)
}

var _ = Describe("The options of the controller-manager", func() {
	It("have the shared defaults of each controller, and name the lease after the controller", func() {
		o := NewOptions()
		Expect(o.KubeAPIQPS).To(BeEquivalentTo(20))
		Expect(o.KubeAPIBurst).To(Equal(30))
		Expect(o.MetricsBindAddress).To(Equal(":8443"))
		Expect(o.MetricsSecure).To(BeTrue())
		Expect(o.HealthProbeBindAddress).To(Equal(":8081"))
		Expect(o.IncidentsFromAPIServer).To(BeFalse())
		Expect(o.ConcurrentReconciles).To(Equal(1))
		Expect(o.LeaderElection.LeaderElect).To(BeTrue())
		Expect(o.LeaderElection.ResourceLock).To(Equal("leases"))

		for _, name := range ControllerNames {
			completed := parse("--controller="+name, lease)
			Expect(completed.LeaderElection.ResourceName).To(Equal(name))
		}

		Expect(parse("--controller=ttl", lease, "--leader-elect-resource-name=other").LeaderElection.ResourceName).
			To(Equal("other"))
	})

	DescribeTable("refuse a process with no controller, with an unknown controller, or with more than one",
		func(message string, args ...string) {
			Expect(parse(append(args, lease)...).Validate()).To(ConsistOf(MatchError(ContainSubstring(message))))
		},
		Entry("no --controller", "--controller is required: one of drainer, lifecycle, nodeconditions, quarantine, "+
			"remediation, revalidation, ttl"),
		Entry("an unknown name", `--controller "scheduler" is not a controller`, "--controller=scheduler"),
		Entry("two names in one flag", "--controller takes exactly one controller, got 2: quarantine, drainer",
			"--controller=quarantine,drainer"),
		Entry("the flag twice", "--controller takes exactly one controller, got 2: ttl, nodeconditions",
			"--controller=ttl", "--controller=nodeconditions"),
	)

	It("accept the flags of the chart of each controller", func() {
		own := map[string][]string{
			Drainer:   {"--device-config=/etc/drainer/devices.json"},
			Lifecycle: {"--test-namespace=kube-accelerator-health-operator"},
			TTL:       {"--incident-ttl=336h"},
		}

		for _, name := range ControllerNames {
			Expect(parse(chartFlags(name, own[name]...)...).Validate()).To(BeEmpty(), name)
			Expect(parse(chartFlags(name, append(own[name], "--incidents-from-apiserver")...)...).Validate()).
				To(BeEmpty(), name)
		}
	})

	It("keep the flags and the defaults of the controllers that have their own", func() {
		o := NewOptions()
		Expect(o.Drainer.DeviceConfig).To(BeEmpty())
		Expect(o.Lifecycle.TestNamespace).To(BeEmpty())
		Expect(o.TTL.IncidentTTL).To(Equal(14 * 24 * time.Hour))

		completed := parse(chartFlags(Drainer, "--device-config=/devices.json")...)
		Expect(completed.Drainer.DeviceConfig).To(Equal("/devices.json"))

		// Outside a pod, nothing sets the namespace of the tests.
		Expect(parse(chartFlags(Lifecycle)...).Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"--test-namespace is required outside a pod"))))
		Expect(parse(chartFlags(Lifecycle, "--test-namespace=Not_A_Namespace")...).Validate()).To(ConsistOf(
			MatchError(ContainSubstring(`--test-namespace "Not_A_Namespace" is not a namespace name`))))

		Expect(parse(chartFlags(TTL, "--incident-ttl=59s")...).Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"--incident-ttl must be at least 1m0s, got 59s"))))
	})

	// A wrong value of the chart stops the start, and does not run with no effect.
	DescribeTable("refuse a flag of a controller that the process does not run",
		func(controller, flag, message string) {
			Expect(parse(chartFlags(controller, flag)...).Validate()).To(ConsistOf(MatchError(ContainSubstring(
				message))))
		},
		Entry("the device kinds in the quarantine controller", Quarantine, "--device-config=/devices.json",
			"--device-config is a flag of the controller drainer, which this process does not run"),
		Entry("the namespace of the tests in the drainer", Drainer, "--test-namespace=tests",
			"--test-namespace is a flag of the controller lifecycle, which this process does not run"),
		Entry("the TTL in the node condition controller", NodeConditions, "--incident-ttl=1h",
			"--incident-ttl is a flag of the controller ttl, which this process does not run"),
	)

	It("take the number of the concurrent passes of each controller, and refuse a number below one", func() {
		own := map[string][]string{Lifecycle: {"--test-namespace=kube-accelerator-health-operator"}}

		for _, name := range ControllerNames {
			Expect(parse(chartFlags(name, own[name]...)...).ConcurrentReconciles).To(Equal(1), name)

			for _, n := range []string{"0", "-1"} {
				Expect(parse(chartFlags(name, append(own[name], "--concurrent-reconciles="+n)...)...).Validate()).
					To(ConsistOf(MatchError(ContainSubstring("--concurrent-reconciles must be at least 1, got "+n))),
						name)
			}

			if name == Quarantine || name == Lifecycle {
				continue
			}

			completed := parse(chartFlags(name, append(own[name], "--concurrent-reconciles=8")...)...)
			Expect(completed.Validate()).To(BeEmpty(), name)
			Expect(completed.ConcurrentReconciles).To(Equal(8), name)
		}
	})

	// The circuit breaker of the quarantine checks, cordons and records in separate calls, and the gang reconciler of
	// the lifecycle controller works on single pods.
	DescribeTable("refuse more than one concurrent pass for the controllers whose passes are not safe at the same time",
		func(controller, message string, own ...string) {
			Expect(parse(chartFlags(controller, append(own, "--concurrent-reconciles=2")...)...).Validate()).
				To(ConsistOf(MatchError(ContainSubstring(message))))
		},
		Entry("the quarantine controller", Quarantine,
			"--concurrent-reconciles must be 1 for the quarantine controller, got 2: its circuit breaker"),
		Entry("the lifecycle controller", Lifecycle,
			"--concurrent-reconciles must be 1 for the lifecycle controller, got 2: its gang reconciler",
			"--test-namespace=kube-accelerator-health-operator"),
	)

	// The apiserver serves the preflight webhook. The lifecycle controller opens no webhook port.
	It("read the file of --tracing-config-file when they complete, and refuse a file that they cannot read",
		func() {
			Expect(parse("--controller=quarantine", lease).Tracing).To(BeNil())

			path := filepath.Join(GinkgoT().TempDir(), "tracing.yaml")
			Expect(os.WriteFile(path, []byte("apiVersion: apiserver.config.k8s.io/v1\nkind: TracingConfiguration\n"+
				"endpoint: collector:4317\n"), 0o600)).To(Succeed())
			Expect(parse("--controller=quarantine", lease, "--tracing-config-file="+path).Tracing).To(
				HaveField("Endpoint", HaveValue(Equal("collector:4317"))))

			o := NewOptions()
			Expect(flagSet(o).Parse([]string{"--controller=quarantine", lease,
				"--tracing-config-file=" + path + ".missing"})).To(Succeed())

			_, err := o.Complete(context.Background())
			Expect(err).To(MatchError(ContainSubstring("failed to read the tracing configuration")))
		})

	It("have no flags of a webhook server", func() {
		for _, flag := range []string{"--webhook-bind-address=:9443", "--webhook-tls-cert-file=/tls.crt",
			"--webhook-tls-private-key-file=/tls.key", "--webhook-tls-min-version=VersionTLS12"} {
			Expect(flagSet(NewOptions()).Parse([]string{"--controller=lifecycle", flag})).To(MatchError(
				ContainSubstring("unknown flag")), flag)
		}
	})

	It("reject the shared options out of range, as each controller did", func() {
		Expect(parse("--controller=quarantine", lease, "--kube-api-qps=0", "--kube-api-burst=0",
			"--metrics-bind-address=8080", "--leader-elect-resource-lock=configmaps").Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--kube-api-qps must be positive")),
			MatchError(ContainSubstring("--kube-api-burst must be positive")),
			MatchError(ContainSubstring("--metrics-bind-address must be host:port or 0")),
			MatchError(ContainSubstring("--leader-elect-resource-lock must be leases"))))
		Expect(parse("--controller=quarantine").Validate()).To(ConsistOf(MatchError(ContainSubstring(
			"--leader-elect-resource-namespace is required outside a pod"))))
		Expect(parse("--controller=quarantine", "--leader-elect=false").Validate()).To(BeEmpty())
	})
})
