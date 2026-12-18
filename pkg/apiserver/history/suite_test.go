package history

import (
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
)

// TestHistory runs the specs of the history. The Writers of the specs write their reports in process, to the storage
// of the IncidentReports of the apiserver: a SQLite file in a temporary folder. The end-to-end tests read the reports
// through the kube-apiserver.
func TestHistory(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "History Suite")
}

// reports is the storage of the IncidentReports that the specs share: the specs use their own node names.
var reports *incidentreport.REST

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)

	reports = newReports(sqliteDecorator())
})

// sqliteDecorator returns the storage decorator of a new SQLite file in a temporary folder, as with --sqlite-path.
func sqliteDecorator() generic.StorageDecorator {
	return sqlite.NewDecorator(filepath.Join(GinkgoT().TempDir(), "incidentreports.db"))
}

// newReports returns the storage of the IncidentReports of the apiserver over the storage of decorator, as the
// apiserver makes it. It closes the storage at the end of the spec or of the suite.
func newReports(decorator generic.StorageDecorator) *incidentreport.REST {
	GinkgoHelper()

	storage, err := incidentreport.NewREST(server.Scheme, server.RESTOptions(incidentreport.Resource, decorator),
		clock.RealClock{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(storage.Destroy)

	return storage
}
