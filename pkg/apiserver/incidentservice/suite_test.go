package incidentservice

import (
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/utils/clock"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestIncidentService(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incident Service Suite")
}

var (
	// env is the API server of the suite. The service writes the Incidents with a client of the API server, with no
	// cache.
	env *testenv.Environment

	// reports is the storage of the IncidentReports where the history of the specs writes, in process, as in the
	// apiserver: a SQLite file in a temporary folder.
	reports *incidentreport.REST
)

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	reports = newReports(filepath.Join(GinkgoT().TempDir(), "incidentreports.db"))
})

// newReports returns the storage of the IncidentReports in the SQLite file at path, as the apiserver makes it. It
// closes the storage at the end of the spec or of the suite.
func newReports(path string) *incidentreport.REST {
	GinkgoHelper()

	storage, err := incidentreport.NewREST(server.Scheme, server.RESTOptions(incidentreport.Resource,
		sqlite.NewDecorator(path)), clock.RealClock{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(storage.Destroy)

	return storage
}
