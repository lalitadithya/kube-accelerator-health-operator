package app_test

import (
	"context"
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// The start of the apiserver, which stops on a ValidationTest that does not load or that a revalidation cannot run.
var _ = Describe("The start of the apiserver with the ValidationTests", func() {
	DescribeTable("fails, with an error that names the rule and the test or the cause",
		func(ctx SpecContext, revalidatedTest string, files []string, messages []string) {
			policy := "start-" + utilrand.String(5)

			if revalidatedTest != "" {
				createRevalidationPolicy(ctx, policy, revalidatedTest)
			}

			testServer, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{Full: true},
				"--validation-test-dirs="+testFolder(files...),
			)
			if err == nil {
				DeferCleanup(testServer.Stop)
			}

			Expect(err).To(MatchError(ContainSubstring("failed to load the rules and the tests")))

			for _, message := range messages {
				Expect(err).To(MatchError(ContainSubstring(strings.ReplaceAll(message, "<policy>", policy))))
			}
		},
		Entry(
			"a glob pattern of a ValidationTest that does not parse",
			"",
			[]string{badGlobTestFile},
			[]string{"failed to load the ValidationTests", "spec.envPatterns", "NCCL_["},
		),
		Entry(
			"a revalidation rule that names a ValidationTest of no file",
			"dcgm-diag",
			[]string{fmt.Sprintf(loopbackTestFile, "loopback")},
			[]string{
				"failed to check the tests of the PipelinePolicies",
				"the revalidation of rule <policy>/node-failures names the ValidationTest dcgm-diag, which no test file " +
					"has",
			},
		),
	)
})

// createRevalidationPolicy creates a PipelinePolicy whose rule node-failures revalidates with test, until the spec ends.
func createRevalidationPolicy(ctx context.Context, name, test string) {
	GinkgoHelper()

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "node-failures",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Revalidation: &incidentv1alpha1.RevalidationSection{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: test}},
				},
			}},
		},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})
}
