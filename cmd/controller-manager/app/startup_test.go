package app_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// withFlags returns the flags of a start that needs no other input.
func withFlags(flags ...string) func(context.Context) []string {
	return func(context.Context) []string { return flags }
}

// withDeviceKinds writes a DeviceConfiguration with the YAML kinds to a file, and returns the flags of a start with it.
func withDeviceKinds(kinds string) func(context.Context) []string {
	return func(context.Context) []string {
		path := filepath.Join(GinkgoT().TempDir(), "devices.yaml")
		Expect(os.WriteFile(path, []byte("apiVersion: accelerator-health.node.x-k8s.io/v1alpha1\n"+
			"kind: DeviceConfiguration\nspec:\n  kinds: "+kinds+"\n"), 0o600)).To(Succeed())

		return []string{"--controllers=incident", "--device-config=" + path}
	}
}

// writePodFile writes a pod file with content, and returns its path.
func writePodFile(content string) string {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "pod.yaml")
	Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

	return path
}

// withLogCollectorPod writes a pod file with content, and returns the flags of a start of the logcollector with it.
func withLogCollectorPod(content string) func(context.Context) []string {
	return func(context.Context) []string {
		return []string{"--controllers=logcollector", "--log-collector-pod-file=" + writePodFile(content),
			"--log-collector-namespace=" + metav1.NamespaceDefault}
	}
}

// withBrokenPolicy creates the PipelinePolicy start-broken, whose rule broken does not compile, until the spec ends.
func withBrokenPolicy(ctx context.Context) []string {
	create(ctx, &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: "start-broken"},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{{Name: "broken",
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
				Expression: "incident.type =="}}},
			Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}}}})

	return []string{"--controllers=incident"}
}

// The start of the controller-manager, which stops on a flag or an input that it cannot use.
var _ = Describe("The start of the controller-manager", func() {
	DescribeTable("ends with the exit code 1, and the error names the flag or the input that is not valid",
		func(ctx SpecContext, flags func(context.Context) []string, messages []string) {
			args := append([]string{"--kubeconfig=" + kubeconfig, "--leader-elect=false",
				"--use-service-account-credentials=false", "--metrics-bind-address=0",
				"--health-probe-bind-address=0"}, flags(ctx)...)

			session, err := gexec.Start(exec.Command(binary, args...), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())

			Eventually(session).WithTimeout(time.Minute).Should(gexec.Exit(1))

			for _, message := range messages {
				Expect(string(session.Err.Contents())).To(ContainSubstring(message))
			}
		},
		Entry("an unknown controller in --controllers", withFlags("--controllers=incident,scheduler"),
			[]string{"--controllers:", "is not a controller: use one of quarantine"}),
		Entry("--controllers that runs no controller", withFlags("--controllers=-incident"),
			[]string{"runs no controller"}),
		Entry("an --incident-ttl of less than 1m", withFlags("--controllers=incident", "--incident-ttl=59s"),
			[]string{"--incident-ttl must be at least 1m0s, got 59s"}),
		Entry("an action twice in --remediation-action-priority", withFlags("--controllers=remediation",
			"--remediation-action-priority=REBOOT,COMPONENT_RESET,REBOOT"),
			[]string{"--remediation-action-priority must list each action once, with no empty action"}),
		// NVSentinel: data-models/pkg/model/partial_remediation_test.go: TestPartialRemediationEntityTypesValidate/empty entity type name
		Entry("a device kind of --device-config with letters that are not lowercase, as the chart of NVSentinel "+
			"names it", withDeviceKinds(`{GPU_UUID: {devices: [{resourceNames: [nvidia.com/gpu]}]}}`),
			[]string{"GPU_UUID", "must have lowercase letters only, as the component kind of an incident"}),
		Entry("a field of --log-collector-pod-file that a v1 Pod does not have",
			withLogCollectorPod("apiVersion: v1\nkind: Pod\nspec:\n  containerz: []\n"),
			[]string{"failed to load the log collector pod", "strict decoding error: unknown field", "spec.containerz"}),
		Entry("a PipelinePolicy whose rule does not compile", withBrokenPolicy,
			[]string{"failed to compile the PipelinePolicies", "start-broken/broken",
				"failed to compile match.all[0].expression: invalid rule expression"}),
	)
})
