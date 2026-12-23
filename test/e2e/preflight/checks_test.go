//go:build e2e

package preflight

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

var _ = Describe("The preflight checks of a pod", Ordered, func() {
	var node, namespace, other string

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.Real)
		namespace = createPrivilegedNamespace(ctx, preflightPrefix)
		other = f.CreateNamespace(ctx, otherPrefix)

		f.UsePolicies(ctx, preflightPolicy(inheritCheck, plainCheck),
			checkTest(inheritCheck, []string{"E2E_FABRIC_*"}, []string{fabricVolume + "*"}),
			checkTest(plainCheck, nil, nil))

		Eventually(ctx, func() ([]string, error) {
			return dryRunChecks(ctx, namespace)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Equal([]string{inheritCheck,
			plainCheck}), "the kube-apiserver does not call the webhook for a pod of %s", namespace)
	})

	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: webhook injected per-container inheritance config on both pods
	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: preflight init containers pass (exitCode=0)
	It("runs the stand-in checks of its Preflight rule before the containers of a pod with a GPU, each with the "+
		"workload variables and mounts of the glob lists of its test", func(ctx SpecContext) {
		pods := f.CreateGPUPods(ctx, namespace, node, 1, withFabric)
		f.WaitForPodsRunning(ctx, namespace, pods)

		pod, err := f.GetPod(ctx, namespace, pods[0])
		Expect(err).NotTo(HaveOccurred())
		Expect(initContainerNames(pod)).To(Equal([]string{inheritCheck, plainCheck}))

		messages := map[string]string{}

		for _, status := range pod.Status.InitContainerStatuses {
			Expect(status.State.Terminated).NotTo(BeNil(), "the check %s has not ended", status.Name)
			Expect(status.State.Terminated.ExitCode).To(BeZero(), "the check %s failed", status.Name)
			messages[status.Name] = status.State.Terminated.Message
		}

		Expect(messages).To(Equal(map[string]string{inheritCheck: node + "/e2e/mounted", plainCheck: node + "//"}))
	})

	It("never sends a pod of another namespace to the webhook: while the webhook cannot answer, a pod with a GPU "+
		"fails in the namespace of the rule, and runs with no check in another namespace", func(ctx SpecContext) {
		breakWebhook(ctx)
		DeferCleanup(func(ctx context.Context) { restoreWebhook(ctx) })

		Eventually(ctx, func() error {
			_, err := dryRunChecks(ctx, namespace)

			return err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(MatchError(ContainSubstring(
			"failed calling webhook")))

		pods := f.CreateGPUPods(ctx, other, node, 1)
		f.WaitForPodsRunning(ctx, other, pods)

		pod, err := f.GetPod(ctx, other, pods[0])
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.Spec.InitContainers).To(BeEmpty())
	})
})
