package evaluator

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("The tests of the rules of the RemediationPolicies", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// The revalidation stage keeps these tests for each open failure.
	It("give the tests of every rule that matches a failure, each once, in order", func(ctx SpecContext) {
		tests := loadTests(ctx, policy(uniqueName("policy"),
			withTests(rule("dcgm-diag", incidentMatch("incident.type == 'DeviceFailed'")), "dcgm-diag-test"),
			withTests(rule("dcgm-and-nccl", incidentMatch("incident.type == 'DeviceFailed'")),
				"nccl-test", "dcgm-diag-test"),
			withTests(rule("dcgm-diag-memory", incidentMatch("incident.type == 'NodeFailed'")),
				"dcgm-diag-memory-test"),
			rule("no-tests", incidentMatch("true"))))

		entry := gpuFailure("GPU-0")

		Expect(tests.Empty()).To(BeFalse())
		Expect(tests.Matched(ctx, &entry, liveNode())).To(Equal([]string{"dcgm-diag-test", "nccl-test"}))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
	It("are empty when no rule names a test", func(ctx SpecContext) {
		tests := loadTests(ctx, policy(uniqueName("policy"), rule("no-tests", incidentMatch("true"))))

		entry := gpuFailure("GPU-0")

		Expect(tests.Empty()).To(BeTrue())
		Expect(tests.Matched(ctx, &entry, liveNode())).To(BeEmpty())
	})
})
