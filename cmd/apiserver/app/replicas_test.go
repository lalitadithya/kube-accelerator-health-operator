package app_test

import (
	"context"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// revisionOf returns a resourceVersion as a number, and fails the spec when it is not one.
func revisionOf(resourceVersion string) uint64 {
	GinkgoHelper()

	revision, err := strconv.ParseUint(resourceVersion, 10, 64)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// startReplica starts an apiserver on the database, and returns it and the client configuration of the admin user.
func startReplica(ctx context.Context, database string, user string) (*apiservertesting.TestServer, *rest.Config) {
	GinkgoHelper()

	replica, err := apiservertesting.StartTestServer(
		ctx,
		serverKubeconfig,
		certDir,
		apiservertesting.Options{MongoDB: replicaSet},
		"--mongodb-database="+database,
	)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(replica.Stop)

	config, err := replica.AdminConfig(ctx, env, user)
	Expect(err).NotTo(HaveOccurred())

	return replica, config
}

// Two replicas of the apiserver in the MongoDB mode share one database, and the pages of a list can reach both.
var _ = Describe("Two replicas of the apiserver on MongoDB", Ordered, func() {
	var (
		first  *rest.Config
		second *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		database := replicaSet.NewDatabase()

		_, first = startReplica(ctx, database, "apiserver-replica-0-admin")
		_, second = startReplica(ctx, database, "apiserver-replica-1-admin")
	})

	It("continues on one replica a list of reports that the other replica paged, with writes between the pages",
		func(ctx SpecContext) {
			for _, nodeName := range []string{"node-replicas-1", "node-replicas-2"} {
				_, _, err := createReport(ctx, first, newReport(nodeName))
				Expect(err).NotTo(HaveOccurred())
			}

			page, err := listReports(first, map[string]string{"limit": "1"})
			Expect(err).NotTo(HaveOccurred())

			revision := page.ResourceVersion
			names := reportNames(page)
			pageReplica := second
			otherReplica := first

			for page.Continue != "" {
				for _, replica := range []*rest.Config{second, first} {
					_, _, err := createReport(ctx, replica, newReport("node-replicas-later-"+utilrand.String(6)))
					Expect(err).NotTo(HaveOccurred())
				}

				page, err = listReports(pageReplica, map[string]string{"limit": "1", "continue": page.Continue})
				Expect(err).NotTo(HaveOccurred())
				Expect(page.ResourceVersion).To(Equal(revision))

				names = append(names, reportNames(page)...)
				pageReplica, otherReplica = otherReplica, pageReplica
			}

			Expect(names).To(HaveLen(2))

			exactList := map[string]string{
				"resourceVersion":      revision,
				"resourceVersionMatch": "Exact",
			}

			all, err := listReports(second, exactList)
			Expect(err).NotTo(HaveOccurred())
			Expect(reportNames(all)).To(Equal(names))
		},
	)

	It("lists on one replica, with no resourceVersion, an Incident that the other replica wrote just before",
		func(ctx SpecContext) {
			created := createIncident(ctx, apiServerClient(first), "node-replicas-consistent-list")

			list := &incidentv1alpha1.IncidentList{}
			Expect(incidentsClient(second).List(ctx, list)).To(Succeed())
			Expect(list.Items).To(ContainElement(HaveField("ObjectMeta.Name", created.Name)))
			Expect(revisionOf(list.ResourceVersion)).To(BeNumerically(">=", revisionOf(created.ResourceVersion)))
		},
	)

	It("serves on each replica the Incidents that the other replica writes", func(ctx SpecContext) {
		created := createIncident(ctx, apiServerClient(first), "node-replicas-incident")

		cacheGetOptions := &client.GetOptions{Raw: &metav1.GetOptions{ResourceVersion: "0"}}
		servedBySecond := func() error {
			return incidentsClient(second).Get(
				ctx,
				client.ObjectKeyFromObject(created),
				&incidentv1alpha1.Incident{},
				cacheGetOptions,
			)
		}

		Eventually(ctx, servedBySecond).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(Succeed())
	})
})

// An apiserver that starts on the database of an apiserver that stopped, as after a restart of the one replica.
var _ = Describe("An apiserver on the database of an apiserver that stopped", func() {
	It("serves the Incident that the stopped apiserver wrote, and gives its next write a larger resourceVersion",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()

			stopped, stoppedConfig := startReplica(ctx, database, "apiserver-stopped-admin")
			written := newIncident("node-restart")
			Expect(apiServerClient(stoppedConfig).Create(ctx, written)).To(Succeed())
			Expect(stopped.Stop()).To(Succeed())

			_, restartedConfig := startReplica(ctx, database, "apiserver-restarted-admin")
			restartedClient := apiServerClient(restartedConfig)
			served := getIncident(ctx, restartedClient, written.Name)
			Expect(served).To(And(
				HaveField("UID", written.UID),
				HaveField("ResourceVersion", written.ResourceVersion),
				HaveField("Spec", Equal(written.Spec)),
			))

			patch := client.MergeFrom(served.DeepCopy())
			served.Labels = map[string]string{"example.com/pool": "training"}
			Expect(restartedClient.Patch(ctx, served, patch)).To(Succeed())
			Expect(revisionOf(served.ResourceVersion)).To(BeNumerically(">", revisionOf(written.ResourceVersion)))
		},
	)
})
