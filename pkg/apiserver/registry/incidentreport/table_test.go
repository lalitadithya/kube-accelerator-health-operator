package incidentreport

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// columnNames returns the names of the columns of table, and their priorities.
func columnNames(table *metav1.Table) ([]string, []int32) {
	var names []string

	var priorities []int32

	for _, column := range table.ColumnDefinitions {
		names = append(names, column.Name)
		priorities = append(priorities, column.Priority)
	}

	return names, priorities
}

// listOf returns the list of the reports of a storage with them.
func listOf(reports ...*v1alpha1.IncidentReport) runtime.Object {
	GinkgoHelper()

	list, err := newStorage(reports...).List(genericapirequest.NewContext(), nil)
	Expect(err).NotTo(HaveOccurred())

	return list
}

var _ = Describe("The table of the IncidentReports", func() {
	It("has the columns name, node, agent, reason, status and age, and the wide columns component and action",
		func() {
			table, err := newStorage().ConvertToTable(genericapirequest.NewContext(), listOf(), nil)
			Expect(err).NotTo(HaveOccurred())

			names, priorities := columnNames(table)
			Expect(names).To(Equal([]string{"Name", "Node", "Agent", "Reason", "Status", "Age", "Component", "Action"}))
			Expect(priorities).To(Equal([]int32{0, 0, 0, 0, 0, 0, 1, 1}))
			Expect(table.ColumnDefinitions[0].Format).To(Equal("name"))
			Expect(table.Rows).To(BeEmpty())
		})

	// metrics-server: pkg/api/table_test.go: TestNodeList_ConvertToTable
	It("has a row for each report of a list, with a cell for each column, and the report as the object", func() {
		node := nodeFailure("report1", "node-1", 5*time.Minute)
		gpu := gpuFailure("report2", "node-2", "gpu-1a2b", 3*time.Hour)

		table, err := newStorage().ConvertToTable(genericapirequest.NewContext(), listOf(node, gpu), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Rows).To(HaveLen(2))
		Expect(table.Rows[0].Cells).To(Equal([]any{"report1", "node-1", "health-check", "DeviceFellOffBus", "CRITICAL",
			"5m", "node/node-1", "REBOOT"}))
		Expect(table.Rows[1].Cells).To(Equal([]any{"report2", "node-2", "gpu-health-monitor", "GpuDoubleBitEccError",
			"CRITICAL", "3h", "gpu/gpu-1a2b", "COMPONENT_RESET"}))
		Expect(table.Rows[1].Object.Object).To(BeAssignableToTypeOf(&v1alpha1.IncidentReport{}))
		Expect(table.Rows[1].Object.Object).To(HaveField("Name", "report2"))
	})

	It("keeps the resourceVersion, the continue token and the remaining count of a list", func() {
		list := &v1alpha1.IncidentReportList{ListMeta: metav1.ListMeta{ResourceVersion: "7", Continue: "next",
			RemainingItemCount: ptr.To[int64](3)}}

		table, err := newStorage().ConvertToTable(genericapirequest.NewContext(), list, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.ResourceVersion).To(Equal("7"))
		Expect(table.Continue).To(Equal("next"))
		Expect(table.RemainingItemCount).To(Equal(ptr.To[int64](3)))
	})

	It("converts one report to one row, with the resourceVersion of the report", func() {
		report := nodeFailure("report1", "node-1", time.Minute)
		report.ResourceVersion = "5"

		table, err := newStorage().ConvertToTable(genericapirequest.NewContext(), report, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.ResourceVersion).To(Equal("5"))
		Expect(table.Rows).To(HaveLen(1))
		Expect(table.Rows[0].Cells[0]).To(Equal("report1"))
	})

	It("has no columns when the client asks for no headers", func() {
		table, err := newStorage().ConvertToTable(genericapirequest.NewContext(),
			listOf(nodeFailure("report1", "node-1", time.Minute)), &metav1.TableOptions{NoHeaders: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(table.ColumnDefinitions).To(BeEmpty())
		Expect(table.Rows).To(HaveLen(1))
	})

	// Kubernetes: pkg/printers/internalversion/printers.go: translateTimestampSince
	It("prints the age <unknown> for a report with no creation time", func() {
		report := nodeFailure("report1", "node-1", 0)
		report.CreationTimestamp = metav1.Time{}

		table, err := newStorage().ConvertToTable(genericapirequest.NewContext(), report, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Rows[0].Cells[5]).To(Equal("<unknown>"))
	})

	DescribeTable("prints the kind and the identifier of each impacted entity as the component, with commas between",
		func(impacts []v1alpha1.ReportImpact, want string) {
			report := nodeFailure("report1", "node-1", time.Minute)
			report.Spec.Impacts = impacts

			table, err := newStorage().ConvertToTable(genericapirequest.NewContext(), report, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(table.Rows[0].Cells[6]).To(Equal(want))
		},
		Entry("a device, by its ID", []v1alpha1.ReportImpact{{ComponentKind: "gpu", ID: "gpu-1a2b"}}, "gpu/gpu-1a2b"),
		Entry("a node, by its name", []v1alpha1.ReportImpact{{ComponentKind: "node", Name: "node-1"}}, "node/node-1"),
		Entry("a group of nodes, by a label",
			[]v1alpha1.ReportImpact{{ComponentKind: "nodegroup", Label: "rack=rack-10"}}, "nodegroup/rack=rack-10"),
		Entry("two devices, in the order of the impacts", []v1alpha1.ReportImpact{
			{ComponentKind: "nic", Name: "eth1"}, {ComponentKind: "gpu", ID: "gpu-0"}}, "nic/eth1,gpu/gpu-0"),
		Entry("an identifier with no kind", []v1alpha1.ReportImpact{{ID: "gpu-1a2b"}}, "gpu-1a2b"),
		Entry("a kind with no identifier", []v1alpha1.ReportImpact{{ComponentKind: "gpu"}}, "gpu"),
		Entry("no kind and no identifier", []v1alpha1.ReportImpact{{}}, ""),
		Entry("no impact", nil, ""),
	)

	It("prints no action for a report with no recovery ladder", func() {
		report := nodeFailure("report1", "node-1", time.Minute)
		report.Spec.RecoveryLadder = nil
		report.Spec.Status = v1alpha1.ReportStatusResolved

		table, err := newStorage().ConvertToTable(genericapirequest.NewContext(), report, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(table.Rows[0].Cells[4]).To(Equal("RESOLVED"))
		Expect(table.Rows[0].Cells[7]).To(Equal(""))
	})

	It("returns an error for an object that is not a report", func() {
		_, err := newStorage().ConvertToTable(genericapirequest.NewContext(), &metav1.Status{}, nil)
		Expect(err).To(MatchError(ContainSubstring("cannot convert *v1.Status")))
	})
})
