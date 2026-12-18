package incidentreport

import (
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	testingclock "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/install"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
)

// TestIncidentReport runs the specs of the storage of the IncidentReports. The
// storage keeps the reports of each spec in a SQLite database file in a
// temporary folder, so the suite starts no API server.
func TestIncidentReport(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "IncidentReport Storage Suite")
}

// now is the time of the fake clock of the specs.
var now = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)

// newStorage returns the storage of the reports, in a new SQLite database file, and a clock at now. Its scheme
// has the types of the apiserver, as the scheme of the server, and it keeps the JSON of v1alpha1. The reports go to
// the database with no check, so they keep their names and creation times. The revision of each write is its
// resourceVersion, from 2.
func newStorage(reports ...*v1alpha1.IncidentReport) *REST {
	GinkgoHelper()

	scheme := runtime.NewScheme()
	install.Install(scheme)

	storage, err := NewREST(scheme, generic.RESTOptions{
		StorageConfig: &storagebackend.ConfigForResource{
			Config: storagebackend.Config{
				Codec: serializer.NewCodecFactory(scheme).LegacyCodec(v1alpha1.APIGroupVersion)},
			GroupResource: Resource,
		},
		Decorator:      sqlite.NewDecorator(filepath.Join(GinkgoT().TempDir(), "incidentreports.db")),
		ResourcePrefix: Resource.Resource,
	}, testingclock.NewFakePassiveClock(now))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(storage.Destroy)

	ctx := genericapirequest.NewContext()

	for _, report := range reports {
		key, err := storage.store.KeyFunc(ctx, report.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(storage.store.Storage.Create(ctx, key, report.DeepCopy(), nil, 0, false)).To(Succeed())
	}

	return storage
}

// nodeFailure returns a report of a critical failure of the node, created age
// before now. The agent suggests a reboot.
func nodeFailure(name, node string, age time.Duration) *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))},
		Spec: v1alpha1.IncidentReportSpec{
			Impact: v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeNode, ComponentKind: "node", Name: node,
				Node: node},
			Agent:          "health-check",
			Reason:         "DeviceFellOffBus",
			Status:         v1alpha1.ReportStatusCritical,
			RecoveryLadder: []v1alpha1.ReportRecoveryStep{{Scope: v1alpha1.ReportScopeNode, SuggestedAction: "REBOOT"}},
		},
	}
}

// gpuFailure returns a report of a critical failure of a GPU of the node,
// created age before now. The agent suggests a reset of the GPU, then a
// reboot.
func gpuFailure(name, node, gpu string, age time.Duration) *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))},
		Spec: v1alpha1.IncidentReportSpec{
			Impact: v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeDevice, ComponentKind: "GPU", ID: gpu, Node: node},
			Agent:  "gpu-health-monitor",
			Reason: "GpuDoubleBitEccError",
			Status: v1alpha1.ReportStatusCritical,
			RecoveryLadder: []v1alpha1.ReportRecoveryStep{
				{Scope: v1alpha1.ReportScopeDevice, SuggestedAction: "COMPONENT_RESET"},
				{Scope: v1alpha1.ReportScopeNode, SuggestedAction: "REBOOT"}},
		},
	}
}
