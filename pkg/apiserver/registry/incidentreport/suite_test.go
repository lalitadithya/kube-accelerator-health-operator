package incidentreport

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	testingclock "k8s.io/utils/clock/testing"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// TestIncidentReport runs the specs of the table of the IncidentReports.
func TestIncidentReport(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "IncidentReport Table Suite")
}

// now is the time of the fake clock of the specs.
var now = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)

// newREST returns the storage of the reports with a clock at now and no store: the table reads no store.
func newREST() *REST {
	return &REST{clock: testingclock.NewFakePassiveClock(now)}
}

// nodeFailure returns a report of a critical failure of the node, created age before now, with the action REBOOT.
func nodeFailure(name, nodeName string, age time.Duration) *incidentv1alpha1.IncidentReport {
	return &incidentv1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))},
		Spec: incidentv1alpha1.IncidentReportSpec{
			Node: nodeName,
			Impacts: []incidentv1alpha1.ReportImpact{
				{
					Scope:         incidentv1alpha1.ScopeNode,
					ComponentKind: "node",
					Name:          nodeName,
				},
			},
			Agent:          "monitors/health-check",
			Reason:         "DeviceFellOffBus",
			Status:         incidentv1alpha1.ReportStatusCritical,
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
		},
	}
}
