//go:build e2e

package incidents

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestIncidents runs the end-to-end specs of the Incidents.
func TestIncidents(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incidents end-to-end suite")
}

// allIncidentsPolicy is the PipelinePolicy of the suite: its rule selects each incident, and turns no stage on.
func allIncidentsPolicy() *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-all-incidents"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "all-incidents",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "true",
					}},
				},
				Remediation: &incidentv1alpha1.RemediationSection{Enabled: false},
			}},
		},
	}
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)

	f.UsePolicies(ctx, allIncidentsPolicy())
})
