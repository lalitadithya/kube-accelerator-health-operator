package app_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The Incidents of the apiserver, through the watch cache", func() {
	It("serves a streamed list: an ADDED event for each Incident, then a BOOKMARK with the annotation "+
		"k8s.io/initial-events-end",
		func(ctx SpecContext) {
			incidentsClient := apiServerClient(incidentsAdmin)
			for _, name := range []string{"streamed-list-a", "streamed-list-b"} {
				createIncident(ctx, incidentsClient, name)
			}

			listOptions := &client.ListOptions{
				Raw: &metav1.ListOptions{
					SendInitialEvents:    ptr.To(true),
					AllowWatchBookmarks:  true,
					ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan,
				},
			}

			watcher, err := incidentsClient.Watch(ctx, &incidentv1alpha1.IncidentList{}, listOptions)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(watcher.Stop)

			var added []string

			event := nextEvent(watcher)
			for ; event.Type == watch.Added; event = nextEvent(watcher) {
				added = append(added, event.Object.(*incidentv1alpha1.Incident).Name)
			}

			Expect(added).To(ContainElements("streamed-list-a", "streamed-list-b"))
			Expect(event.Type).To(Equal(watch.Bookmark), "%v", event.Object)
			Expect(event.Object).To(HaveField(
				"ObjectMeta.Annotations",
				HaveKeyWithValue(metav1.InitialEventsAnnotationKey, "true"),
			))
		},
	)
})
