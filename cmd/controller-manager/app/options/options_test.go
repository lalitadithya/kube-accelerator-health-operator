package options

import (
	"context"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// flagSet returns the flags of o in one flag set, as the command adds them.
func flagSet(o *Options) *pflag.FlagSet {
	fs := pflag.NewFlagSet("controller-manager", pflag.ContinueOnError)

	for _, f := range o.Flags().FlagSets {
		fs.AddFlagSet(f)
	}

	return fs
}

// outsidePod are the flags of the namespaces that a pod gives, for the specs outside a pod.
var outsidePod = []string{"--leader-elect-resource-namespace=kube-accelerator-health-operator",
	"--service-account-namespace=kube-accelerator-health-operator", "--test-namespace=kube-accelerator-health-operator"}

// parse returns the options of the controller-manager after the flags in args, completed.
func parse(args ...string) CompletedOptions {
	GinkgoHelper()

	o := NewOptions()
	Expect(flagSet(o).Parse(args)).To(Succeed())

	completed, err := o.Complete(context.Background())
	Expect(err).NotTo(HaveOccurred())

	return completed
}

// chartFlags returns the flags of the Deployment of the chart, with more.
func chartFlags(more ...string) []string {
	return append(append([]string{"--controllers=*", "--metrics-bind-address=:8443",
		"--health-probe-bind-address=:8081", "--v=2", "--logging-format=json", "--kube-api-qps=20",
		"--kube-api-burst=40", "--quarantine-qps=300", "--quarantine-burst=600", "--drainer-qps=500",
		"--drainer-burst=1000", "--drainer-concurrent-reconciles=1", "--device-config=/etc/devices/devices.json",
		"--remediation-cool-down=10m", "--incident-ttl=336h"}, outsidePod...), more...)
}

// applied returns the configuration of the controllers of the options.
func applied(o CompletedOptions) config.ControllerManagerConfiguration {
	GinkgoHelper()

	var cfg config.ControllerManagerConfiguration
	Expect(o.ApplyTo(&cfg)).To(Succeed())

	return cfg
}

var _ = Describe("The options of the controller-manager", func() {
	It("run each controller with one lease, and give each client its own rate limit by default", func() {
		o := parse(outsidePod...)
		Expect(o.Validate()).To(BeEmpty())
		Expect(o.EnabledControllers()).To(Equal(ControllerNames))
		Expect(o.LeaderElection.ResourceName).To(Equal("controller-manager"))
		Expect(o.LeaderElection.LeaderElect).To(BeTrue())
		Expect(o.LeaderElection.ResourceLock).To(Equal("leases"))
		Expect(o.UseServiceAccountCredentials).To(BeTrue())
		Expect(o.KubeAPIQPS).To(BeEquivalentTo(20))
		Expect(o.KubeAPIBurst).To(Equal(40))
		Expect(o.MetricsBindAddress).To(Equal(":8443"))
		Expect(o.MetricsSecure).To(BeTrue())
		Expect(o.HealthProbeBindAddress).To(Equal(":8081"))
		Expect(o.IncidentsFromAPIServer).To(BeFalse())

		cfg := applied(o)
		Expect(cfg.Quarantine.Client).To(Equal(config.ClientConfiguration{QPS: 300, Burst: 600}))
		Expect(cfg.Drainer.Client).To(Equal(config.ClientConfiguration{QPS: 500, Burst: 1000}))
		Expect(cfg.Remediation.Client).To(Equal(config.ClientConfiguration{QPS: 500, Burst: 1000}))
		Expect(cfg.Remediation.CoolDown).To(Equal(10 * time.Minute))
		Expect(cfg.Remediation.ActionPriority).To(BeEmpty())
		Expect(cfg.Lifecycle.Client).To(Equal(config.ClientConfiguration{QPS: 700, Burst: 1400}))
		Expect(cfg.TTL.Client).To(Equal(config.ClientConfiguration{QPS: 200, Burst: 400}))
		Expect(cfg.NodeConditions.Client).To(Equal(config.ClientConfiguration{QPS: 200, Burst: 400}))
		Expect(cfg.Incident.Client).To(Equal(config.ClientConfiguration{QPS: 200, Burst: 400}))
		Expect(cfg.Drainer.ConcurrentReconciles).To(Equal(1))
		Expect(cfg.Incident.ConcurrentReconciles).To(Equal(1))
		Expect(cfg.TTL.IncidentTTL).To(Equal(14 * 24 * time.Hour))

		Expect(parse(append(outsidePod, "--leader-elect-resource-name=other")...).LeaderElection.ResourceName).
			To(Equal("other"))
	})

	DescribeTable("run the controllers of --controllers, as kube-controller-manager does",
		func(controllers string, enabled ...string) {
			o := parse(append(outsidePod, "--controllers="+controllers)...)
			Expect(o.Validate()).To(BeEmpty())
			Expect(o.EnabledControllers()).To(Equal(enabled))
		},
		Entry("one controller", "ttl", TTL),
		Entry("two controllers", "nodeconditions,quarantine", Quarantine, NodeConditions),
		Entry("each controller but one", "*,-ttl", Quarantine, Drainer, Remediation, Lifecycle, NodeConditions,
			Incident),
		Entry("a name before its removal", "ttl,-ttl,*", Quarantine, Drainer, Remediation, Lifecycle, TTL,
			NodeConditions, Incident),
		Entry("each controller but the incident controller", "*,-incident", Quarantine, Drainer, Remediation,
			Lifecycle, TTL, NodeConditions),
		Entry("the incident controller only", "incident", Incident),
	)

	DescribeTable("refuse --controllers with an unknown controller, or with no controller",
		func(controllers, message string) {
			Expect(parse(append(outsidePod, "--controllers="+controllers)...).Validate()).To(ConsistOf(
				MatchError(ContainSubstring(message))))
		},
		Entry("an unknown name", "ttl,scheduler", `--controllers: "scheduler" is not a controller`),
		Entry("an unknown name to turn off", "*,-scheduler", `--controllers: "scheduler" is not a controller`),
		Entry("only a removal", "-ttl", `--controllers "-ttl" runs no controller`),
	)

	It("accept the flags of the chart", func() {
		Expect(parse(chartFlags()...).Validate()).To(BeEmpty())
		Expect(parse(chartFlags("--incidents-from-apiserver")...).Validate()).To(BeEmpty())
	})

	It("give each controller its own flag set, with its QPS, its burst and its own flags", func() {
		fss := NewOptions().Flags()

		own := map[string][]string{
			Quarantine: {},
			Drainer:    {"drainer-concurrent-reconciles", "device-config"},
			Remediation: {"remediation-concurrent-reconciles", "remediation-cool-down",
				"remediation-action-priority"},
			Lifecycle:      {"test-namespace"},
			TTL:            {"ttl-concurrent-reconciles", "incident-ttl"},
			NodeConditions: {"nodeconditions-concurrent-reconciles"},
			Incident:       {"incident-concurrent-reconciles"},
		}

		for _, name := range ControllerNames {
			fs := fss.FlagSet(name + " controller")

			for _, flag := range append([]string{name + "-qps", name + "-burst"}, own[name]...) {
				Expect(fs.Lookup(flag)).NotTo(BeNil(), "--%s in the flag set of %s", flag, name)
			}
		}
	})

	It("run the incident controller last, after the controllers whose results it reads", func() {
		Expect(ControllerNames).To(HaveExactElements(Quarantine, Drainer, Remediation, Lifecycle, TTL,
			NodeConditions, Incident))
		Expect(Incident).To(Equal("incident"))
	})

	It("give the incident controller 200 QPS, a burst of 400 and one pass by default, and apply its flags",
		func() {
			Expect(applied(parse(outsidePod...)).Incident).To(Equal(config.IncidentControllerConfiguration{
				Client: config.ClientConfiguration{QPS: 200, Burst: 400}, ConcurrentReconciles: 1}))

			o := parse(chartFlags("--incident-qps=50", "--incident-burst=60", "--incident-concurrent-reconciles=3")...)
			Expect(o.Validate()).To(BeEmpty())
			Expect(applied(o).Incident).To(Equal(config.IncidentControllerConfiguration{
				Client: config.ClientConfiguration{QPS: 50, Burst: 60}, ConcurrentReconciles: 3}))
		})

	It("apply the flags of each controller to its configuration", func() {
		cfg := applied(parse(chartFlags("--quarantine-qps=50", "--quarantine-burst=60", "--ttl-concurrent-reconciles=4",
			"--test-namespace=tests", "--nodeconditions-qps=7",
			"--remediation-action-priority=COMPONENT_RESET,REBOOT")...))
		Expect(cfg.Quarantine.Client).To(Equal(config.ClientConfiguration{QPS: 50, Burst: 60}))
		Expect(cfg.Remediation.ActionPriority).To(Equal([]string{"COMPONENT_RESET", "REBOOT"}))
		Expect(cfg.TTL.ConcurrentReconciles).To(Equal(4))
		Expect(cfg.Lifecycle.TestNamespace).To(Equal("tests"))
		Expect(cfg.NodeConditions.Client.QPS).To(BeEquivalentTo(7))
		Expect(cfg.Drainer.DeviceConfig).To(Equal("/etc/devices/devices.json"))
	})

	DescribeTable("refuse a rate limit, a number of passes or a TTL out of range",
		func(flag, message string) {
			Expect(parse(chartFlags(flag)...).Validate()).To(ConsistOf(MatchError(ContainSubstring(message))))
		},
		Entry("no QPS", "--quarantine-qps=0", "--quarantine-qps must be positive, got 0"),
		Entry("no burst", "--lifecycle-burst=0", "--lifecycle-burst must be positive, got 0"),
		Entry("no pass", "--remediation-concurrent-reconciles=0",
			"--remediation-concurrent-reconciles must be at least 1, got 0"),
		Entry("no QPS of the incident controller", "--incident-qps=0", "--incident-qps must be positive, got 0"),
		Entry("no pass of the incident controller", "--incident-concurrent-reconciles=0",
			"--incident-concurrent-reconciles must be at least 1, got 0"),
		Entry("a short TTL", "--incident-ttl=59s", "--incident-ttl must be at least 1m0s, got 59s"),
		Entry("no cool-down", "--remediation-cool-down=0s", "--remediation-cool-down must be positive, got 0s"),
		Entry("a test namespace that is not a name", "--test-namespace=Not_A_Namespace",
			`--test-namespace "Not_A_Namespace" is not a namespace name`),
		Entry("an empty action in the priority list", "--remediation-action-priority=REBOOT,,COMPONENT_RESET",
			`--remediation-action-priority must list each action once, with no empty action, got `+
				`"REBOOT,,COMPONENT_RESET"`),
		Entry("an action twice in the priority list", "--remediation-action-priority=REBOOT,COMPONENT_RESET,REBOOT",
			`--remediation-action-priority must list each action once, with no empty action, got `+
				`"REBOOT,COMPONENT_RESET,REBOOT"`),
	)

	It("need the namespaces of a pod outside a pod, only for the parts that run", func() {
		Expect(parse().Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--service-account-namespace is required outside a pod")),
			MatchError(ContainSubstring("--test-namespace is required outside a pod")),
			MatchError(ContainSubstring("--leader-elect-resource-namespace is required outside a pod"))))
		Expect(parse("--controllers=ttl", "--leader-elect=false", "--use-service-account-credentials=false").
			Validate()).To(BeEmpty())
	})

	It("read the file of --tracing-config-file when they complete, and refuse a file that they cannot read",
		func() {
			Expect(parse(outsidePod...).Tracing).To(BeNil())

			path := filepath.Join(GinkgoT().TempDir(), "tracing.yaml")
			Expect(os.WriteFile(path, []byte("apiVersion: apiserver.config.k8s.io/v1\nkind: TracingConfiguration\n"+
				"endpoint: collector:4317\n"), 0o600)).To(Succeed())
			Expect(parse(append(outsidePod, "--tracing-config-file="+path)...).Tracing).To(
				HaveField("Endpoint", HaveValue(Equal("collector:4317"))))

			o := NewOptions()
			Expect(flagSet(o).Parse(append(outsidePod, "--tracing-config-file="+path+".missing"))).To(Succeed())

			_, err := o.Complete(context.Background())
			Expect(err).To(MatchError(ContainSubstring("failed to read the tracing configuration")))
		})

	It("have no flags of a webhook server, and no flag of one controller for each process", func() {
		for _, flag := range []string{"--webhook-bind-address=:9443", "--webhook-tls-cert-file=/tls.crt",
			"--controller=ttl", "--concurrent-reconciles=2"} {
			Expect(flagSet(NewOptions()).Parse([]string{flag})).To(MatchError(ContainSubstring("unknown flag")), flag)
		}
	})

	It("reject the shared options out of range", func() {
		Expect(parse(append(outsidePod, "--kube-api-qps=0", "--kube-api-burst=0", "--metrics-bind-address=8080",
			"--leader-elect-resource-lock=configmaps")...).Validate()).To(ConsistOf(
			MatchError(ContainSubstring("--kube-api-qps must be positive")),
			MatchError(ContainSubstring("--kube-api-burst must be positive")),
			MatchError(ContainSubstring("--metrics-bind-address must be host:port or 0")),
			MatchError(ContainSubstring("--leader-elect-resource-lock must be leases"))))
	})
})
