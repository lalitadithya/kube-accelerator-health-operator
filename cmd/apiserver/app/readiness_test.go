package app_test

import (
	"context"
	"net/http"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"k8s.io/client-go/rest"

	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// badValue is the MongoDB error code BadValue: the client sends no command again, and no change stream resumes.
const badValue = 2

// The check storage-incidents of /readyz, which passes after the first list of the watch cache of the Incidents.
var _ = Describe("The readiness of the apiserver in the MongoDB mode", func() {
	startServer := func(ctx context.Context, database string) (*apiservertesting.TestServer, *rest.Config) {
		GinkgoHelper()

		testServer, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir,
			apiservertesting.Options{MongoDB: replicaSet}, "--mongodb-database="+database)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(testServer.Stop)

		return testServer, &rest.Config{Host: testServer.URL, Timeout: 10 * time.Second,
			TLSClientConfig: rest.TLSClientConfig{CAData: testServer.CA}}
	}

	failObjects := func(ctx context.Context, database string, commands ...string) {
		GinkgoHelper()

		Expect(replicaSet.FailCommand(ctx, 0, commands, bson.D{{Key: "errorCode", Value: badValue},
			{Key: "namespace", Value: database + ".incidents_objects"}})).To(Succeed())
		DeferCleanup(replicaSet.FailCommandOff)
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

		Eventually(ctx, readyz(ctx, probe)).Should(ContainSubstring("[-]storage-incidents failed"))
		Consistently(ctx, readyz(ctx, probe)).WithTimeout(2 * time.Second).
			Should(ContainSubstring("[-]storage-incidents failed"))

		Expect(replicaSet.FailCommandOff(ctx)).To(Succeed())
		Eventually(ctx, readyz(ctx, probe)).Should(ContainSubstring("[+]storage-incidents ok"))
		Eventually(ctx, func() int {
			code, _ := tryGet(ctx, probe, "/readyz", "")

			return code
		}).Should(Equal(http.StatusOK))
	})

	It("stays ready while the cache lists again after an error of its change stream, and until the cache is ready",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			testServer, probe := startServer(ctx, database)
			Eventually(ctx, readyz(ctx, probe)).Should(ContainSubstring("[+]storage-incidents ok"))

			admin, err := testServer.AdminConfig(ctx, env, "apiserver-readiness-admin")
			Expect(err).NotTo(HaveOccurred())

			watchCode := func() int {
				code, _ := tryGet(ctx, admin, groupVersionPath+"/incidents?watch=1&timeoutSeconds=1", "")

				return code
			}
			Expect(watchCode()).To(Equal(http.StatusOK))

			failObjects(ctx, database, "getMore", "find")

			Eventually(ctx, watchCode).Should(Equal(http.StatusTooManyRequests))
			Consistently(ctx, readyz(ctx, probe)).WithTimeout(3 * time.Second).
				Should(ContainSubstring("[+]storage-incidents ok"))
			Expect(watchCode()).To(Equal(http.StatusTooManyRequests))

			Expect(replicaSet.FailCommandOff(ctx)).To(Succeed())
			Eventually(ctx, watchCode).Should(Equal(http.StatusOK))

			code, body := get(ctx, probe, "/readyz?verbose", "")
			Expect(code).To(Equal(http.StatusOK), string(body))
		})
})
