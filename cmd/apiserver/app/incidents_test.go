package app_test

import (
	"context"
	"net/http"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// incidentsClient returns a client of the Incidents in the group of the apiserver, for the user of config.
func incidentsClient(config *rest.Config) client.WithWatch {
	GinkgoHelper()

	watchClient, err := client.NewWithWatch(config, client.Options{Scheme: kubeclient.NewScheme(true)})
	Expect(err).NotTo(HaveOccurred())

	return watchClient
}

// newIncident returns the Incident of the node as the incident service writes it: an unresolved entry and the nodeMeta.
func newIncident(name string) *incidentv1alpha1.Incident {
	return &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.IncidentSpec{
			Incidents: []incidentv1alpha1.IncidentEntry{{
				Type:     incidentv1alpha1.IncidentTypeNodeFailed,
				Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: name},
				Impact:   []incidentv1alpha1.Impact{{Reason: "XidError79", Agent: "monitors/health-check", Revision: 1}},
			}},
			NodeMeta: &incidentv1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")},
		},
	}
}

// createIncident creates the Incident of the node, and deletes it at the end of the spec.
func createIncident(ctx context.Context, kubeClient client.Client, name string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := newIncident(name)
	Expect(kubeClient.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(kubeClient.Delete(ctx, newIncident(name)))).To(Succeed())
	})

	return incident
}

// getIncident gets the Incident of the node.
func getIncident(ctx context.Context, kubeClient client.Client, name string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{}
	Expect(kubeClient.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// applyStatus applies the status of a stage with its field manager, as the store of the stages does.
func applyStatus(
	ctx context.Context,
	kubeClient client.Client,
	incident *incidentv1alpha1.Incident,
	fieldManager string,
	status *incidentv1alpha1.IncidentStatus,
) {
	GinkgoHelper()

	_, err := kubeclient.ApplyStatus(ctx, kubeClient, incident, status, fieldManager, false)
	Expect(err).NotTo(HaveOccurred())
}

// watchFrom starts a watch of the Incident of the node from the resourceVersion, and stops it at the end of the spec.
func watchFrom(ctx context.Context, watchClient client.WithWatch, name, resourceVersion string) watch.Interface {
	GinkgoHelper()

	listOptions := &client.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("metadata.name", name),
		Raw:           &metav1.ListOptions{ResourceVersion: resourceVersion},
	}

	watcher, err := watchClient.Watch(ctx, &incidentv1alpha1.IncidentList{}, listOptions)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(watcher.Stop)

	return watcher
}

// nextEvent returns the next event of the watch.
func nextEvent(watcher watch.Interface) watch.Event {
	GinkgoHelper()

	var event watch.Event
	Eventually(watcher.ResultChan()).Should(Receive(&event))

	return event
}

var _ = Describe("The Incidents of the apiserver in the MongoDB mode", func() {

	It("creates an Incident with no status and the generation 1, and gets and lists it", func(ctx SpecContext) {
		adminClient := incidentsClient(incidentsAdmin)
		incident := newIncident("create")
		incident.Labels = map[string]string{"example.com/pool": "training"}
		incident.Status.Drain = &incidentv1alpha1.DrainStatus{Rule: "gpu-failures"}
		Expect(adminClient.Create(ctx, incident)).To(Succeed())
		DeferCleanup(adminClient.Delete, newIncident("create"))

		Expect(incident.UID).NotTo(BeEmpty())
		Expect(incident.ResourceVersion).NotTo(BeEmpty())
		Expect(incident.Generation).To(BeEquivalentTo(1))
		Expect(incident.Status).To(BeZero(), "a create cannot set the status")

		Expect(getIncident(ctx, adminClient, "create")).To(And(
			HaveField("UID", incident.UID),
			HaveField("Spec", Equal(newIncident("create").Spec)),
		))

		list := &incidentv1alpha1.IncidentList{}
		Expect(adminClient.List(ctx, list, client.MatchingLabels{"example.com/pool": "training"})).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", "create")))
		Expect(list.ResourceVersion).NotTo(BeEmpty())
	})

	It("keeps the statuses and the conditions of two stages that apply the status with their own field managers",
		func(ctx SpecContext) {
			adminClient := incidentsClient(incidentsAdmin)
			incident := createIncident(ctx, adminClient, "two-stages")

			quarantined := incidentv1alpha1.StageCondition(
				incident,
				incidentv1alpha1.ConditionQuarantined,
				incidentv1alpha1.ReasonSucceeded,
				"Quarantined",
			)
			quarantineStatus := &incidentv1alpha1.IncidentStatus{
				Quarantine: &incidentv1alpha1.QuarantineStatus{Rule: "gpu-failures"},
				Conditions: []metav1.Condition{quarantined},
			}
			applyStatus(ctx, adminClient, incident, "quarantine", quarantineStatus)

			drained := incidentv1alpha1.StageCondition(
				incident,
				incidentv1alpha1.ConditionDrained,
				incidentv1alpha1.ReasonInProgress,
				"Draining",
			)
			drainStatus := &incidentv1alpha1.IncidentStatus{
				Drain:      &incidentv1alpha1.DrainStatus{Rule: "gpu-failures"},
				Conditions: []metav1.Condition{drained},
			}
			applyStatus(ctx, adminClient, incident, "drainer", drainStatus)

			stored := getIncident(ctx, adminClient, "two-stages")
			Expect(stored.Status.Quarantine).To(Equal(&incidentv1alpha1.QuarantineStatus{Rule: "gpu-failures"}))
			Expect(stored.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{Rule: "gpu-failures"}))
			Expect(stored.Status.Conditions).To(ConsistOf(
				HaveField("Type", incidentv1alpha1.ConditionQuarantined),
				HaveField("Type", incidentv1alpha1.ConditionDrained),
			))
			Expect(stored.ManagedFields).To(ContainElements(
				And(HaveField("Manager", "quarantine"), HaveField("Subresource", "status")),
				And(HaveField("Manager", "drainer"), HaveField("Subresource", "status")),
			))
			Expect(stored.Generation).To(BeEquivalentTo(1), "a write of the status keeps the generation")

			unquarantined := incidentv1alpha1.StageCondition(
				stored,
				incidentv1alpha1.ConditionQuarantined,
				incidentv1alpha1.ReasonUnquarantined,
				"Unquarantined",
			)
			unquarantinedStatus := &incidentv1alpha1.IncidentStatus{Conditions: []metav1.Condition{unquarantined}}
			applyStatus(ctx, adminClient, stored, "quarantine", unquarantinedStatus)

			stored = getIncident(ctx, adminClient, "two-stages")
			Expect(stored.Status.Quarantine).To(BeNil())
			Expect(stored.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{Rule: "gpu-failures"}))

			quarantinedCondition := meta.FindStatusCondition(stored.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
			Expect(quarantinedCondition).To(HaveField("Reason", incidentv1alpha1.ReasonUnquarantined))

			drainedCondition := meta.FindStatusCondition(stored.Status.Conditions, incidentv1alpha1.ConditionDrained)
			Expect(drainedCondition).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))
		},
	)

	It("keeps the status at a write of the resource, and the spec at a write of the status, and increments the "+
		"generation only at a change of the spec",
		func(ctx SpecContext) {
			adminClient := incidentsClient(incidentsAdmin)
			incident := createIncident(ctx, adminClient, "generation")
			quarantineStatus := &incidentv1alpha1.IncidentStatus{
				Quarantine: &incidentv1alpha1.QuarantineStatus{Rule: "gpu-failures"},
			}
			applyStatus(ctx, adminClient, incident, "quarantine", quarantineStatus)

			incident = getIncident(ctx, adminClient, "generation")
			incident.Spec.Incidents[0].Impact[0].Resolved = true
			incident.Status.Quarantine = nil
			Expect(adminClient.Update(ctx, incident)).To(Succeed())
			Expect(incident.Generation).To(BeEquivalentTo(2))
			Expect(incident.Status.Quarantine).To(Equal(&incidentv1alpha1.QuarantineStatus{Rule: "gpu-failures"}))

			incident.Labels = map[string]string{"example.com/pool": "inference"}
			Expect(adminClient.Update(ctx, incident)).To(Succeed())
			Expect(incident.Generation).To(BeEquivalentTo(2), "a change of the metadata keeps the generation")

			incident.Spec.Incidents = nil
			incident.Status.Drain = &incidentv1alpha1.DrainStatus{Rule: "gpu-failures"}
			Expect(adminClient.Status().Update(ctx, incident)).To(Succeed())
			Expect(incident.Spec.Incidents).To(HaveLen(1), "a write of the status keeps the spec")
			Expect(incident.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{Rule: "gpu-failures"}))
			Expect(incident.Generation).To(BeEquivalentTo(2))
		},
	)

	It("sends a watch the events of an Incident after the resourceVersion of the watch", func(ctx SpecContext) {
		adminClient := incidentsClient(incidentsAdmin)
		incident := createIncident(ctx, adminClient, "watch")
		start := incident.ResourceVersion

		patch := client.MergeFrom(incident.DeepCopy())
		incident.Labels = map[string]string{"example.com/pool": "training"}
		Expect(adminClient.Patch(ctx, incident, patch)).To(Succeed())
		Expect(adminClient.Delete(ctx, incident)).To(Succeed())

		watcher := watchFrom(ctx, adminClient, "watch", start)

		event := nextEvent(watcher)
		Expect(event.Type).To(Equal(watch.Modified))
		Expect(event.Object).To(HaveField("ObjectMeta.Labels", HaveKeyWithValue("example.com/pool", "training")))

		event = nextEvent(watcher)
		Expect(event.Type).To(Equal(watch.Deleted))
		Expect(event.Object).To(HaveField("ObjectMeta.Name", "watch"))
	})

	It("serves the table of kubectl with the printer columns of the CRD: the pause, the reason of each stage "+
		"condition and the age",
		func(ctx SpecContext) {
			createIncident(ctx, incidentsClient(incidentsAdmin), "table")

			code, body := get(ctx, incidentsAdmin, groupVersionPath+"/incidents/table", tableMediaType)
			Expect(code).To(Equal(http.StatusOK), string(body))

			result := table(body)
			Expect(result.ColumnDefinitions).To(HaveExactElements(
				HaveField("Name", "Name"),
				HaveField("Name", "Paused"),
				HaveField("Name", "Quarantined"),
				HaveField("Name", "Drained"),
				HaveField("Name", "LogCollected"),
				HaveField("Name", "Remediated"),
				HaveField("Name", "Age"),
			))
			Expect(result.Rows).To(ConsistOf(HaveField("Cells", And(
				HaveLen(len(result.ColumnDefinitions)),
				HaveExactElements("table", BeNil(), BeNil(), BeNil(), BeNil(), BeNil(), Not(BeEmpty())),
			))))
		})

	It("authorizes the users with a SubjectAccessReview of its group, not of the group of the CRD",
		func(ctx SpecContext) {
			createIncident(ctx, incidentsClient(incidentsAdmin), "rbac")

			readerGroups := map[string]string{
				"incidents-apiserver-reader": incidentv1alpha1.APIGroupName,
				"incidents-crd-reader":       incidentv1alpha1.GroupVersion.Group,
			}
			for user, group := range readerGroups {
				bindReader(ctx, user, group)
			}

			incidents := &incidentv1alpha1.IncidentList{}
			apiServerReader := incidentsClient(userConfig(incidentsServer, "incidents-apiserver-reader"))
			Expect(apiServerReader.List(ctx, incidents)).To(Succeed())
			Expect(incidents.Items).To(ContainElement(HaveField("Name", "rbac")))

			crdReader := incidentsClient(userConfig(incidentsServer, "incidents-crd-reader"))
			err := crdReader.List(ctx, &incidentv1alpha1.IncidentList{})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		},
	)
})

// bindReader binds a ClusterRole that reads the incidents of group to user, and waits until envtest allows it.
func bindReader(ctx context.Context, user, group string) {
	GinkgoHelper()

	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{group},
			Resources: []string{"incidents"},
			Verbs:     []string{"get", "list"},
		}},
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     user,
		},
		Subjects: []rbacv1.Subject{{
			Kind:     rbacv1.UserKind,
			APIGroup: rbacv1.GroupName,
			Name:     user,
		}},
	}

	for _, object := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(env.Client.Delete, object)
	}

	listAllowed := func(g Gomega) {
		review := &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user,
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Group:    group,
					Resource: "incidents",
					Verb:     "list",
				},
			},
		}
		g.Expect(env.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue())
	}

	Eventually(ctx, listAllowed).
		WithTimeout(eventuallyTimeout).
		WithPolling(pollingInterval).
		Should(Succeed())
}
