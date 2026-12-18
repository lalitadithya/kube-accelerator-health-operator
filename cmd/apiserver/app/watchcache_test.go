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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The Incidents of the apiserver, through the watch cache", func() {
	// client-go asks for a streamed list in place of a list, and lists only when the apiserver refuses it.
	It("serves a streamed list: an ADDED event for each Incident, then a BOOKMARK with the annotation "+
		"k8s.io/initial-events-end", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		for _, name := range []string{"streamed-list-a", "streamed-list-b"} {
			createIncident(ctx, c, name)
		}

		w, err := c.Watch(ctx, &v1alpha1.IncidentList{}, &client.ListOptions{Raw: &metav1.ListOptions{
			SendInitialEvents: ptr.To(true), AllowWatchBookmarks: true,
			ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan}})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(w.Stop)

		var added []string

		event := nextEvent(w)
		for ; event.Type == watch.Added; event = nextEvent(w) {
			added = append(added, event.Object.(*v1alpha1.Incident).Name)
		}

		Expect(added).To(ContainElements("streamed-list-a", "streamed-list-b"))
		Expect(event.Type).To(Equal(watch.Bookmark), "%v", event.Object)
		Expect(event.Object).To(HaveField("ObjectMeta.Annotations",
			HaveKeyWithValue(metav1.InitialEventsAnnotationKey, "true")))
	})

	It("lists with no resourceVersion: the list has an Incident at once after its write", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		incident := createIncident(ctx, c, "consistent-list")

		list := &v1alpha1.IncidentList{}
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
