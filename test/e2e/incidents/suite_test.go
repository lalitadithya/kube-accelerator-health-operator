//go:build e2e

// Package incidents holds the end-to-end tests of the Incidents: the TTL controller, and the writes of the incident
// service of the apiserver for a Node that someone deleted or created again. They also test the node condition
// controller, and the history of the incidents in the apiserver.
package incidents

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

func TestIncidents(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incidents end-to-end suite")
}

// allIncidentsPolicy is the PipelinePolicy of the suite: its rule selects each incident, so the safeguards of the
// apiserver keep the incidents of the specs. It has only a remediation section that is off, so it changes no stage. A
// spec that needs a remediation gives its rule a higher priority.
func allIncidentsPolicy() *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-all-incidents"},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{{
			Name: "all-incidents",
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
				Expression: "true"}}},
			Remediation: &v1alpha1.RemediationSection{Enabled: false},
		}}},
	}
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)

	// UsePolicies restarts the apiserver, which reads the policies when it starts.
	f.UsePolicies(ctx, nil, allIncidentsPolicy())
})
