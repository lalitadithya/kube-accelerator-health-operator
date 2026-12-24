package incidentreport

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The table of the IncidentReports", func() {
	DescribeTable("prints the kind and the identifier of each impacted entity as the component, with commas between",
		func(impacts []incidentv1alpha1.ReportImpact, want string) {
			report := nodeFailure("report1", "node-1", time.Minute)
			report.Spec.Impacts = impacts

			table, err := newREST().ConvertToTable(genericapirequest.NewContext(), report, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Rows[0].Cells[6]).To(Equal(want))
		},
		Entry(
			"a group of nodes, by a label",
			[]incidentv1alpha1.ReportImpact{{ComponentKind: "nodegroup", Label: "rack=rack-10"}},
			"nodegroup/rack=rack-10",
		),
		Entry(
			"two devices, in the order of the impacts",
			[]incidentv1alpha1.ReportImpact{
				{ComponentKind: "nic", Name: "eth1"},
				{ComponentKind: "gpu", ID: "gpu-0"},
			},
			"nic/eth1,gpu/gpu-0",
		),
		Entry("a kind with no identifier", []incidentv1alpha1.ReportImpact{{ComponentKind: "gpu"}}, "gpu"),
		Entry("no impact", nil, ""),
	)

	It("prints no action for a report with no recovery ladder", func() {
		report := nodeFailure("report1", "node-1", time.Minute)
		report.Spec.RecoveryLadder = nil
		report.Spec.Status = incidentv1alpha1.ReportStatusResolved

		table, err := newREST().ConvertToTable(genericapirequest.NewContext(), report, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Rows[0].Cells[4]).To(Equal("RESOLVED"))
		Expect(table.Rows[0].Cells[7]).To(Equal(""))
	})
})
