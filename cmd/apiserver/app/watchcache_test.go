package app_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The Incidents of the apiserver, through the watch cache", func() {
	It("serves a streamed list: an ADDED event for each Incident, then a BOOKMARK with the annotation "+
		"k8s.io/initial-events-end", func(ctx SpecContext) {
		c := apiServerClient(incidentsAdmin)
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
})
