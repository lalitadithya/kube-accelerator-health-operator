package incidentcontroller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The preconditions of a pass", func() {
	DescribeTable("let the controller write nothing to an open fault with autoResolveOnValidation",
		func(ctx SpecContext, prepare func(ctx context.Context, name string)) {
			name := uniqueName("precondition")
			createIncident(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
				withTests(gpuImpact("GPU-0", xidError))))
			prepare(ctx, name)
			p := &passes{}

			startController(ctx, env.Config, p)

			writesNothing(ctx, p, name)
			Expect(p.applies.Load()).To(BeZero())
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, gpuImpact("GPU-0", xidError))).
				To(HaveField("Resolved", BeFalse()))
		},
		Entry("a deleted Incident that a finalizer keeps, with Remediated Succeeded at its generation",
			func(ctx context.Context, name string) {
				markDeleted(ctx, name)
				recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			}),
		Entry("a paused Incident, with Remediated Succeeded at its generation", func(ctx context.Context, name string) {
			pause(ctx, name)
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
		}),
		Entry("an Incident with no condition Remediated", func(context.Context, string) {}),
		Entry("an Incident whose remediation is in progress", func(ctx context.Context, name string) {
			recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
		}),
		Entry("an Incident whose remediation failed", func(ctx context.Context, name string) {
			recordRemediated(ctx, name, v1alpha1.ReasonFailed)
		}),
		Entry("an Incident with Remediated Succeeded at an older generation, before a new report of the agent",
			func(ctx context.Context, name string) {
				recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
				Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
					withTests(gpuImpact("GPU-1", xidError))))).To(Succeed())
				incident := getIncident(ctx, name)
				Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated)).
					To(HaveField("ObservedGeneration", BeNumerically("<", incident.Generation)))
			}),
	)
})
