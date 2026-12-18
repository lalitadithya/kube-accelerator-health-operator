package app_test

import (
	"net/http"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	pipelinev1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

var _ = Describe("The Incidents of the apiserver, through the watch cache", func() {
	It("refuses a watch-list with an ERROR event, so that client-go lists and then watches", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		createIncident(ctx, c, "watch-list")

		// The feature checker of k8s.io/apiserver does not know the storage, so the cache serves no watch-list.
		w, err := c.Watch(ctx, &pipelinev1alpha1.IncidentList{}, &client.ListOptions{Raw: &metav1.ListOptions{
			SendInitialEvents: ptr.To(true), AllowWatchBookmarks: true,
			ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan}})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(w.Stop)

		event := nextEvent(w)
		Expect(event.Type).To(Equal(watch.Error), "%v", event.Object)
		Expect(event.Object).To(HaveField("Message", ContainSubstring("RequestWatchProgress")))
	})

	It("lists with no resourceVersion: the list has an Incident at once after its write", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		incident := createIncident(ctx, c, "consistent-list")

		list := &pipelinev1alpha1.IncidentList{}
		Expect(c.List(ctx, list)).To(Succeed())
		Expect(list.Items).To(ContainElement(HaveField("ObjectMeta.Name", "consistent-list")))
		Expect(revisionOf(list.ResourceVersion)).To(BeNumerically(">=", revisionOf(incident.ResourceVersion)))
	})

	It("adds the readiness of the watch cache of the Incidents to /readyz, and no check of the reports",
		func(ctx SpecContext) {
			code, body := get(ctx, incidentsAdmin, "/readyz?verbose", "")
			Expect(code).To(Equal(http.StatusOK), string(body))
			Expect(string(body)).To(ContainSubstring("[+]storage-incidents ok"))
			Expect(string(body)).NotTo(ContainSubstring("storage-incidentreports"))
		})
})

// revisionOf returns a resourceVersion as a number, and fails the spec when it is not one.
func revisionOf(resourceVersion string) uint64 {
	GinkgoHelper()

	revision, err := strconv.ParseUint(resourceVersion, 10, 64)
	Expect(err).NotTo(HaveOccurred())

	return revision
}
