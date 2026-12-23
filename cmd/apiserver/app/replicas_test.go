package app_test

import (
	"fmt"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// revisionOf returns a resourceVersion as a number, and fails the spec when it is not one.
func revisionOf(resourceVersion string) uint64 {
	GinkgoHelper()

	revision, err := strconv.ParseUint(resourceVersion, 10, 64)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// Two replicas of the apiserver in the MongoDB mode share one database, and the pages of a list can reach both.
var _ = Describe("Two replicas of the apiserver on MongoDB", Ordered, func() {
	var (
		database      string
		first, second *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		database = replicaSet.NewDatabase()

		configs := make([]*rest.Config, 2)

		for i := range configs {
			replica, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, apiservertesting.Options{
				MongoDB: replicaSet}, "--mongodb-database="+database)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(replica.Stop)

			configs[i], err = replica.AdminConfig(ctx, env, fmt.Sprintf("apiserver-replica-%d-admin", i))
			Expect(err).NotTo(HaveOccurred())
		}

		first, second = configs[0], configs[1]
	})

	It("continues on one replica a list of reports that the other replica paged, with writes between the pages",
		func(ctx SpecContext) {
			for _, node := range []string{"node-replicas-1", "node-replicas-2"} {
				_, _, err := createReport(ctx, first, newReport(node))
				Expect(err).NotTo(HaveOccurred())
			}

			page, err := listReports(first, map[string]string{"limit": "1"})
			Expect(err).NotTo(HaveOccurred())

			revision := page.ResourceVersion
			names := reportNames(page)
			replicas := []*rest.Config{second, first}

			for i := 0; page.Continue != ""; i++ {
				for j, replica := range replicas {
					_, _, err := createReport(ctx, replica, newReport(fmt.Sprintf("node-replicas-later-%d-%d", i, j)))
					Expect(err).NotTo(HaveOccurred())
				}

				page, err = listReports(replicas[i%2], map[string]string{"limit": "1", "continue": page.Continue})
				Expect(err).NotTo(HaveOccurred())
				Expect(page.ResourceVersion).To(Equal(revision))

				names = append(names, reportNames(page)...)
			}

			Expect(names).To(HaveLen(2))

			all, err := listReports(second, map[string]string{"resourceVersion": revision,
				"resourceVersionMatch": "Exact"})
			Expect(err).NotTo(HaveOccurred())
			Expect(reportNames(all)).To(Equal(names))
		})

	It("lists on one replica, with no resourceVersion, an Incident that the other replica wrote just before",
		func(ctx SpecContext) {
			created := createIncident(ctx, apiServerClient(first), "node-replicas-consistent-list")

			list := &v1alpha1.IncidentList{}
			Expect(incidentsClient(second).List(ctx, list)).To(Succeed())
			Expect(list.Items).To(ContainElement(HaveField("ObjectMeta.Name", created.Name)))
			Expect(revisionOf(list.ResourceVersion)).To(BeNumerically(">=", revisionOf(created.ResourceVersion)))
		})

	It("serves on each replica the Incidents that the other replica writes", func(ctx SpecContext) {
		created := createIncident(ctx, apiServerClient(first), "node-replicas-incident")

		Eventually(ctx, func() error {
			return incidentsClient(second).Get(ctx, client.ObjectKeyFromObject(created), &v1alpha1.Incident{},
				&client.GetOptions{Raw: &metav1.GetOptions{ResourceVersion: "0"}})
		}).WithTimeout(eventuallyTimeout).WithPolling(pollingInterval).Should(Succeed())
	})
})

// An apiserver that starts on the database of an apiserver that stopped, as after a restart of the one replica.
var _ = Describe("An apiserver on the database of an apiserver that stopped", func() {
	It("serves the Incident that the stopped apiserver wrote, and gives its next write a larger resourceVersion",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()

			start := func(user string) (*apiservertesting.TestServer, client.Client) {
				GinkgoHelper()

				testServer, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir,
					apiservertesting.Options{MongoDB: replicaSet}, "--mongodb-database="+database)
				Expect(err).NotTo(HaveOccurred())
				DeferCleanup(testServer.Stop)

				config, err := testServer.AdminConfig(ctx, env, user)
				Expect(err).NotTo(HaveOccurred())

				return testServer, apiServerClient(config)
			}

			stopped, c := start("apiserver-stopped-admin")
			written := newIncident("node-restart")
			Expect(c.Create(ctx, written)).To(Succeed())
			Expect(stopped.Stop()).To(Succeed())

			_, c = start("apiserver-restarted-admin")
			served := getIncident(ctx, c, written.Name)
			Expect(served).To(And(HaveField("UID", written.UID), HaveField("ResourceVersion", written.ResourceVersion),
				HaveField("Spec", Equal(written.Spec))))

			patch := client.MergeFrom(served.DeepCopy())
			served.Labels = map[string]string{"example.com/pool": "training"}
			Expect(c.Patch(ctx, served, patch)).To(Succeed())
			Expect(revisionOf(served.ResourceVersion)).To(BeNumerically(">", revisionOf(written.ResourceVersion)))
		})
})
