package app_test

import (
	"context"
	"fmt"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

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

		Eventually(ctx, func() error {
			return incidentsClient(second).Get(ctx, client.ObjectKeyFromObject(created), &v1alpha1.Incident{},
				&client.GetOptions{Raw: &metav1.GetOptions{ResourceVersion: "0"}})
		}).Should(Succeed())
	})
})

// reportUntilAccepted sends the incidents to the replica again after Unavailable, as a plugin does, up to 10 times.
func reportUntilAccepted(ctx context.Context, replica *fullServer, incidents ...*incidentv1.Incident) error {
	var err error

	for range 10 {
		if err = replica.report(ctx, incidents...); status.Code(err) != codes.Unavailable {
			return err
		}
	}

	return err
}

// Two replicas of the apiserver in the CRD mode, which read an Incident again after a conflict of their writes.
var _ = Describe("Two replicas of the apiserver in the CRD mode", Ordered, func() {
	var replicas []*fullServer

	BeforeAll(func(ctx SpecContext) {
		replicas = []*fullServer{startFullServer(ctx, apiservertesting.Options{}),
			startFullServer(ctx, apiservertesting.Options{})}
	})

	It("keeps each failure of one node that the two replicas write at the same time", func(ctx SpecContext) {
		node := newNode(ctx)
		reasons := []string{"XidError79", "XidError48", "XidError94", "XidError95", "XidError119", "XidError120"}
		errs := make([]error, len(reasons))

		var wg sync.WaitGroup

		for i, reason := range reasons {
			failure := withReason(nodeFailure(node.Name), reason)

			wg.Go(func() { errs[i] = reportUntilAccepted(ctx, replicas[i%len(replicas)], failure) })
		}

		wg.Wait()

		for _, err := range errs {
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(incidentReasons(ctx, node.Name)).To(ConsistOf(reasons))
	})

	It("writes no Incident for a batch that the other replica wrote, and creates its report", func(ctx SpecContext) {
		node := newNode(ctx)
		failure := nodeFailure(node.Name)
		Expect(replicas[0].report(ctx, failure)).To(Succeed())

		written := &v1alpha1.Incident{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, written)).To(Succeed())
		before := reportsOf(ctx, env.Client, failure)

		Expect(replicas[1].report(ctx, failure)).To(Succeed())

		again := &v1alpha1.Incident{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, again)).To(Succeed())
		Expect(again.ResourceVersion).To(Equal(written.ResourceVersion))
		Expect(reportsOf(ctx, env.Client, failure)).To(HaveLen(len(before) + 1))
	})
})
