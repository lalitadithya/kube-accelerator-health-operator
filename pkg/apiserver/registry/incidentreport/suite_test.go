package incidentreport

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	testingclock "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/install"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/store"
)

// TestIncidentReport runs the specs of the storage of the IncidentReports. The
// storage reads an in-memory store with the reports of each spec, so the suite
// starts no API server.
func TestIncidentReport(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "IncidentReport Storage Suite")
}

// now is the time of the fake clock of the specs.
var now = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)

// newStorage returns the storage of a store with reports, and a clock at now. Its scheme has the types of the
// apiserver, as the scheme of the server.
func newStorage(reports ...*apiserver.IncidentReport) *REST {
	scheme := runtime.NewScheme()
	install.Install(scheme)

	return NewREST(store.NewMemory(reports...), scheme, testingclock.NewFakePassiveClock(now))
}

// nodeFailure returns a report of a critical failure of the node, created age
// before now. The agent suggests a reboot.
func nodeFailure(name, node string, age time.Duration) *apiserver.IncidentReport {
	return &apiserver.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))},
		Spec: apiserver.IncidentReportSpec{
			Impact:         apiserver.Impact{Scope: apiserver.ScopeNode, ComponentKind: "node", Name: node, Node: node},
			Agent:          "health-check",
			Reason:         "DeviceFellOffBus",
			Status:         apiserver.IncidentStatusCritical,
			RecoveryLadder: []apiserver.RecoveryStep{{Scope: apiserver.ScopeNode, SuggestedAction: "REBOOT"}},
		},
	}
}

// gpuFailure returns a report of a critical failure of a GPU of the node,
// created age before now. The agent suggests a reset of the GPU, then a
// reboot.
func gpuFailure(name, node, gpu string, age time.Duration) *apiserver.IncidentReport {
	return &apiserver.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))},
		Spec: apiserver.IncidentReportSpec{
			Impact: apiserver.Impact{Scope: apiserver.ScopeDevice, ComponentKind: "GPU", ID: gpu, Node: node},
			Agent:  "gpu-health-monitor",
			Reason: "GpuDoubleBitEccError",
			Status: apiserver.IncidentStatusCritical,
			RecoveryLadder: []apiserver.RecoveryStep{{Scope: apiserver.ScopeDevice, SuggestedAction: "COMPONENT_RESET"},
				{Scope: apiserver.ScopeNode, SuggestedAction: "REBOOT"}},
		},
	}
}
