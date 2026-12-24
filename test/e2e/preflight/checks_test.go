//go:build e2e

package preflight

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

var _ = Describe("The preflight checks of a pod", Ordered, func() {
	var nodeName, namespace, otherNamespace string

	BeforeAll(func(ctx SpecContext) {
		nodeName = f.SelectNode(ctx, framework.Real)
		namespace = createPrivilegedNamespace(ctx, preflightPrefix)
		otherNamespace = f.CreateNamespace(ctx, otherPrefix)

		f.UsePolicies(
			ctx,
			preflightPolicy(inheritCheck, plainCheck),
			checkTest(inheritCheck, []string{"E2E_FABRIC_*"}, []string{fabricVolume + "*"}),
			checkTest(plainCheck, nil, nil),
		)

		checks := []string{inheritCheck, plainCheck}

		Eventually(ctx, func() ([]string, error) {
			return dryRunChecks(ctx, namespace)
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Equal(checks), "the kube-apiserver does not call the webhook for a pod of %s", namespace)
	})

	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: webhook injected per-container inheritance config on both pods
	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: preflight init containers pass (exitCode=0)
	It("runs the stand-in checks of its Preflight rule before the containers of a pod with a GPU, each with the "+
		"workload variables and mounts of the glob lists of its test",
		func(ctx SpecContext) {
			pods := f.CreateGPUPods(ctx, namespace, nodeName, 1, withFabric)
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

			Expect(messages).To(Equal(map[string]string{
				inheritCheck: nodeName + "/e2e/mounted",
				plainCheck:   nodeName + "//",
			}))
		})

	It("never sends a pod of another namespace to the webhook: while the webhook cannot answer, a pod with a GPU "+
		"fails in the namespace of the rule, and runs with no check in another namespace",
		func(ctx SpecContext) {
			breakWebhook(ctx)
			DeferCleanup(restoreWebhook)

			Eventually(ctx, func() error {
				_, err := dryRunChecks(ctx, namespace)

				return err
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(MatchError(ContainSubstring("failed calling webhook")))

			pods := f.CreateGPUPods(ctx, otherNamespace, nodeName, 1)
			f.WaitForPodsRunning(ctx, otherNamespace, pods)

			pod, err := f.GetPod(ctx, otherNamespace, pods[0])
			Expect(err).NotTo(HaveOccurred())
			Expect(pod.Spec.InitContainers).To(BeEmpty())
		})
})
