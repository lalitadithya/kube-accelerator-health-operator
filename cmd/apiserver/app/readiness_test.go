package app_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mongodb/mongodbtest"
)

// badValue is the MongoDB error code BadValue: the client sends no command again, and no change stream resumes.
const badValue = 2

// failObjects makes MongoDB refuse the commands on the Incidents of the database with BadValue, until the spec ends.
func failObjects(ctx context.Context, database string, commands ...string) {
	GinkgoHelper()

	failPointData := bson.D{
		{Key: "errorCode", Value: badValue},
		{Key: "namespace", Value: database + ".incidents_objects"},
	}
	Expect(replicaSet.FailCommand(ctx, 0, commands, failPointData)).To(Succeed())
	DeferCleanup(replicaSet.FailCommandOff)
}

// The start of the apiserver in the MongoDB mode, with a connection string that has credentials.
var _ = Describe("The start of the apiserver in the MongoDB mode", func() {
	It("fails when MongoDB does not answer, with an error that names the file of the connection string and does "+
		"not show the password",
		func(ctx SpecContext) {
			uri := filepath.Join(GinkgoT().TempDir(), "mongodb-uri")
			connectionString := []byte("mongodb://apiserver:Secret-Password-1@127.0.0.1:1/?replicaSet=rs0\n")
			Expect(os.WriteFile(uri, connectionString, 0o600)).To(Succeed())

			err := tryStartServer(
				ctx,
				apiservertesting.Options{},
				"--mongodb-uri-file="+uri,
				"--mongodb-database="+replicaSet.NewDatabase(),
				"--mongodb-timeout=1s",
				"--mongodb-start-timeout=0s",
			)
			Expect(err).To(MatchError(And(
				ContainSubstring("failed to connect to MongoDB with the connection string in "+uri),
				Not(ContainSubstring("Secret-Password-1")),
			)))
		},
	)

	It("fails for a standalone server of MongoDB, which has no transactions, with an error that names it",
		func(ctx SpecContext) {
			standalone, err := mongodbtest.Start(ctx, mongodbtest.Options{Standalone: true})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(standalone.Stop)

			err = tryStartServer(
				ctx,
				apiservertesting.Options{MongoDB: standalone},
				"--mongodb-database="+standalone.NewDatabase(),
			)
			Expect(err).To(MatchError(ContainSubstring("MongoDB is a standalone server")))
		},
	)
})

// databaseProbePeriod is the time between two reads of the database of the specs of the readiness.
const databaseProbePeriod = 200 * time.Millisecond

// failCounter makes MongoDB refuse the reads of the counter of the Incidents with BadValue, until the spec ends.
func failCounter(ctx context.Context, database string) {
	GinkgoHelper()

	failPointData := bson.D{
		{Key: "errorCode", Value: badValue},
		{Key: "namespace", Value: database + ".incidents_meta"},
	}
	Expect(replicaSet.FailCommand(ctx, 0, []string{"find"}, failPointData)).To(Succeed())
	DeferCleanup(replicaSet.FailCommandOff)
}

// The checks storage-incidents and storage-database of /readyz: the first list of the cache, and the database reads.
var _ = Describe("The readiness of the apiserver in the MongoDB mode", func() {
	startServer := func(ctx context.Context, database string) (*apiservertesting.TestServer, *rest.Config) {
		GinkgoHelper()

		testServer, err := apiservertesting.StartTestServer(
			ctx,
			serverKubeconfig,
			certDir,
			apiservertesting.Options{MongoDB: replicaSet, DatabaseProbePeriod: databaseProbePeriod},
			"--mongodb-database="+database,
		)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(testServer.Stop)

		probe := &rest.Config{
			Host:            testServer.URL,
			Timeout:         10 * time.Second,
			TLSClientConfig: rest.TLSClientConfig{CAData: testServer.CA},
		}

		return testServer, probe
	}

	readyz := func(ctx context.Context, config *rest.Config) func() string {
		return func() string {
			_, body := tryGet(ctx, config, "/readyz?verbose", "")

			return string(body)
		}
	}

	It("is not ready until the first list of the watch cache of the Incidents", func(ctx SpecContext) {
		database := replicaSet.NewDatabase()
		failObjects(ctx, database, "find")
		_, probe := startServer(ctx, database)

		Eventually(ctx, readyz(ctx, probe)).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(ContainSubstring("[-]storage-incidents failed"))
		Consistently(ctx, readyz(ctx, probe)).
			WithTimeout(2 * time.Second).
			Should(ContainSubstring("[-]storage-incidents failed"))

		Expect(replicaSet.FailCommandOff(ctx)).To(Succeed())
		Eventually(ctx, readyz(ctx, probe)).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(ContainSubstring("[+]storage-incidents ok"))

		readyzCode := func() int {
			code, _ := tryGet(ctx, probe, "/readyz", "")

			return code
		}

		Eventually(ctx, readyzCode).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(Equal(http.StatusOK))
	})

	It("is not ready after three failed reads of the database in a row, and is ready again after a read that succeeds",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			_, probe := startServer(ctx, database)
			Eventually(ctx, readyz(ctx, probe)).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(ContainSubstring("[+]storage-database ok"))

			failCounter(ctx, database)
			Eventually(ctx, readyz(ctx, probe)).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(ContainSubstring("[-]storage-database failed"))

			code, body := tryGet(ctx, probe, "/readyz", "")
			Expect(code).To(Equal(http.StatusInternalServerError), string(body))

			Expect(replicaSet.FailCommandOff(ctx)).To(Succeed())
			Eventually(ctx, readyz(ctx, probe)).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(ContainSubstring("[+]storage-database ok"))
		},
	)

	It("stays ready while the cache lists again after an error of its change stream, and until the cache is ready; "+
		"then the cache has the Incident of a write while its change stream fails",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			testServer, probe := startServer(ctx, database)
			Eventually(ctx, readyz(ctx, probe)).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(ContainSubstring("[+]storage-incidents ok"))

			admin, err := testServer.AdminConfig(ctx, env, "apiserver-readiness-admin")
			Expect(err).NotTo(HaveOccurred())

			watchCode := func() int {
				code, _ := tryGet(ctx, admin, groupVersionPath+"/incidents?watch=1&timeoutSeconds=1", "")

				return code
			}
			Expect(watchCode()).To(Equal(http.StatusOK))

			failObjects(ctx, database, "getMore", "find")

			Eventually(ctx, watchCode).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Equal(http.StatusTooManyRequests))
			Consistently(ctx, readyz(ctx, probe)).
				WithTimeout(3 * time.Second).
				Should(ContainSubstring("[+]storage-incidents ok"))
			Expect(watchCode()).To(Equal(http.StatusTooManyRequests))

			failObjects(ctx, database, "getMore")

			adminClient := incidentsClient(admin)
			outage := createIncident(ctx, adminClient, "readiness-outage")

			Expect(replicaSet.FailCommandOff(ctx)).To(Succeed())
			Eventually(ctx, watchCode).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Equal(http.StatusOK))

			code, body := get(ctx, probe, "/readyz?verbose", "")
			Expect(code).To(Equal(http.StatusOK), string(body))

			cacheListOptions := &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "0"}}
			cacheHasOutage := func(g Gomega) {
				cached := &incidentv1alpha1.IncidentList{}
				g.Expect(adminClient.List(ctx, cached, cacheListOptions)).To(Succeed())
				g.Expect(cached.Items).To(ContainElement(HaveField("ObjectMeta.Name", outage.Name)))
			}

			Eventually(ctx, cacheHasOutage).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed())
		},
	)
})
