package incidentreport

import (
	"os"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/mongo"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	testingclock "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/install"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
)

// TestIncidentReport runs the specs of the storage of the IncidentReports.
func TestIncidentReport(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "IncidentReport Storage Suite")
}

// now is the time of the fake clock of the specs.
var now = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)

var (
	// replicaSet is the MongoDB of the suite.
	replicaSet *mongodbtest.Server
	// mongoClient is the client of the storages of the suite.
	mongoClient *mongo.Client
)

var _ = BeforeSuite(func(ctx SpecContext) {
	var err error

	replicaSet, err = mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(replicaSet.Stop)

	mongoClient, err = mongodb.Connect(ctx, replicaSet.URI, 10*time.Second)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(mongodb.Disconnect(mongoClient)).To(Succeed()) })
})

// newStorage returns the storage of the reports in a new database of MongoDB, with the reports and a clock at now.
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
		Decorator:      mongodb.NewDecorator(mongoClient, replicaSet.NewDatabase()),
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

// nodeFailure returns a report of a critical failure of the node, created age before now, with the action REBOOT.
func nodeFailure(name, node string, age time.Duration) *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))},
		Spec: v1alpha1.IncidentReportSpec{
			Node:           node,
			Impacts:        []v1alpha1.ReportImpact{{Scope: v1alpha1.ScopeNode, ComponentKind: "node", Name: node}},
			Agent:          "health-check",
			Reason:         "DeviceFellOffBus",
			Status:         v1alpha1.ReportStatusCritical,
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
		},
	}
}

// gpuFailure returns a report of a critical failure of a GPU of the node, created age before now.
func gpuFailure(name, node, gpu string, age time.Duration) *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(-age))},
		Spec: v1alpha1.IncidentReportSpec{
			Node:    node,
			Impacts: []v1alpha1.ReportImpact{{Scope: v1alpha1.ScopeDevice, ComponentKind: "gpu", ID: gpu}},
			Agent:   "gpu-health-monitor",
			Reason:  "GpuDoubleBitEccError",
			Status:  v1alpha1.ReportStatusCritical,
			RecoveryLadder: []v1alpha1.RecoveryStep{
				{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
				{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
		},
	}
}
