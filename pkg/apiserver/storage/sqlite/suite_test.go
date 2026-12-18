package sqlite_test

import (
	"context"
	"path/filepath"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/conformance"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
)

// suite is the *testing.T of the suite. The conformance tests of k8s.io/apiserver need a *testing.T, so each spec runs
// its test as a subtest of it.
var suite *testing.T

// TestSQLite runs the specs of the SQLite driver, on database files in temporary folders. They need no API server.
func TestSQLite(t *testing.T) {
	suite = t

	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server SQLite Storage Suite")
}

// open opens the SQLite database at path, and closes it at the end of the test.
func open(t conformance.T, path string) mvcc.Driver {
	t.Helper()

	d, err := sqlite.Open(context.Background(), path)
	if err != nil {
		t.Fatalf("failed to open the database: %v", err)
	}

	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Fatalf("failed to close the database: %v", err)
		}
	})

	return d
}

// The SQLite driver serves the IncidentReports, which have no watch, no update and no delete. It creates only, so it
// runs the specs that do not watch, and that do not update or delete an object. It reads each older revision exactly,
// so it also runs the specs of such reads.
var _ = Describe("The SQLite driver on a file", func() {
	conformance.Describe(conformance.Options{
		Suite: func() *testing.T { return suite },
		Name:  "file",
		NewDriver: func(t conformance.T) mvcc.Driver {
			return open(t, filepath.Join(t.TempDir(), "storage.db"))
		},
		OlderReads: true,
		CreateOnly: true,
	})
})
