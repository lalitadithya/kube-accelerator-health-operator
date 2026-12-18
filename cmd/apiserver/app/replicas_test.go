package app_test

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// The chart can run more than one replica of the apiserver in the MongoDB mode: then the replicas keep the Incidents
// and the reports in one database of MongoDB. The aggregator of the kube-apiserver spreads the requests over the
// replicas, so the pages of one list can reach different replicas.
var _ = Describe("Two replicas of the apiserver on MongoDB", Ordered, func() {
	// database is the database of the two replicas, and first and second are their clients of a user in the group
	// system:masters.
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

	It("keeps the reports in the collections incidentreports_objects and incidentreports_meta of MongoDB",
		func(ctx SpecContext) {
			_, created, err := createReport(ctx, first, newReport("node-replicas-0"), nil)
			Expect(err).NotTo(HaveOccurred())

			got := groupClient(second).Get().Resource("incidentreports").Name(created.Name).Do(ctx)
			Expect(got.Error()).NotTo(HaveOccurred())

			db := replicaSet.Admin().Database(database)
			Expect(db.ListCollectionNames(ctx, bson.D{})).To(ContainElements("incidentreports_objects",
				"incidentreports_meta", "incidents_objects", "incidents_meta"))
			Expect(db.Collection("incidentreports_objects").CountDocuments(ctx, bson.D{})).To(BeEquivalentTo(1))
		})

	It("continues on one replica a list of reports that the other replica paged, with writes between the pages",
		func(ctx SpecContext) {
			for _, node := range []string{"node-replicas-1", "node-replicas-2"} {
				_, _, err := createReport(ctx, first, newReport(node), nil)
				Expect(err).NotTo(HaveOccurred())
			}

			page, err := listReports(first, map[string]string{"limit": "1"})
			Expect(err).NotTo(HaveOccurred())

			revision := page.ResourceVersion
			names := reportNames(page)
			replicas := []*rest.Config{second, first}

			// A write on each replica comes before each page, and the pages alternate between the replicas.
			for i := 0; page.Continue != ""; i++ {
				for j, replica := range replicas {
					_, _, err := createReport(ctx, replica, newReport(fmt.Sprintf("node-replicas-later-%d-%d", i, j)),
						nil)
					Expect(err).NotTo(HaveOccurred())
				}

				page, err = listReports(replicas[i%2], map[string]string{"limit": "1", "continue": page.Continue})
				Expect(err).NotTo(HaveOccurred())
				Expect(page.ResourceVersion).To(Equal(revision))

				names = append(names, reportNames(page)...)
			}

			Expect(names).To(HaveLen(3))

			all, err := listReports(second, map[string]string{"resourceVersion": revision,
				"resourceVersionMatch": "Exact"})
			Expect(err).NotTo(HaveOccurred())
			Expect(reportNames(all)).To(Equal(names))
		})

	// A list with no resourceVersion is consistent. The watch cache of the replica serves it when it gets to the
	// current revision of MongoDB, else MongoDB serves it after 3 seconds.
	It("lists on one replica, with no resourceVersion, an Incident that the other replica wrote just before",
		func(ctx SpecContext) {
			created := createIncident(ctx, incidentsClient(first), "node-replicas-consistent-list")

			list := &v1alpha1.IncidentList{}
			Expect(incidentsClient(second).List(ctx, list)).To(Succeed())
			Expect(list.Items).To(ContainElement(HaveField("ObjectMeta.Name", created.Name)))
			Expect(revisionOf(list.ResourceVersion)).To(BeNumerically(">=", revisionOf(created.ResourceVersion)))
		})

	It("serves on each replica the Incidents that the other replica writes", func(ctx SpecContext) {
		created := createIncident(ctx, incidentsClient(first), "node-replicas-incident")

		// The watch cache of the other replica gets the Incident from the change stream of MongoDB.
		Eventually(ctx, func() error {
			return incidentsClient(second).Get(ctx, client.ObjectKeyFromObject(created), &v1alpha1.Incident{},
				&client.GetOptions{Raw: &metav1.GetOptions{ResourceVersion: "0"}})
		}).Should(Succeed())
	})
})
