package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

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
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// incidentSchema is the name of the OpenAPI model of an Incident: the model names of the Go types of the CRDs.
const incidentSchema = "io.x-k8s.node.accelerator-health.v1alpha1.Incident"

// incidentsClient returns a client of the Incidents of the apiserver for the user of config. It has the scheme of the
// controllers with --incidents-from-apiserver: the Incidents are in the group of the apiserver.
func incidentsClient(config *rest.Config) client.WithWatch {
	GinkgoHelper()

	c, err := client.NewWithWatch(config, client.Options{Scheme: kubeclient.NewScheme(true)})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// newIncident returns the Incident of the node, with an open failure and the UID of the Node, as the incident service
// writes it.
func newIncident(name string) *v1alpha1.Incident {
	return &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{
			Incidents: []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeNodeFailed,
				Status: metav1.ConditionTrue, Message: "XID 79"}},
			NodeUID: types.UID(name + "-uid"),
		},
	}
}

// createIncident creates the Incident of the node, and deletes it at the end of the spec.
func createIncident(ctx context.Context, c client.Client, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := newIncident(name)
	Expect(c.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(c.Delete(ctx, newIncident(name)))).To(Succeed())
	})

	return incident
}

// getIncident gets the Incident of the node.
func getIncident(ctx context.Context, c client.Client, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(c.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// applyStatus applies the status of a stage with its field manager, as the store of the stages does.
func applyStatus(ctx context.Context, c client.Client, incident *v1alpha1.Incident, fieldManager string,
	status *v1alpha1.IncidentStatus) {
	GinkgoHelper()

	_, err := kubeclient.ApplyStatus(ctx, c, incident, status, fieldManager, false)
	Expect(err).NotTo(HaveOccurred())
}

// watchFrom starts a watch of the Incident of the node from the resourceVersion, and stops it at the end of the spec.
func watchFrom(ctx context.Context, c client.WithWatch, name, resourceVersion string) watch.Interface {
	GinkgoHelper()

	w, err := c.Watch(ctx, &v1alpha1.IncidentList{}, &client.ListOptions{
		FieldSelector: fields.OneTermEqualSelector("metadata.name", name),
		Raw:           &metav1.ListOptions{ResourceVersion: resourceVersion},
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(w.Stop)

	return w
}

// nextEvent returns the next event of the watch.
func nextEvent(w watch.Interface) watch.Event {
	GinkgoHelper()

	var event watch.Event
	Eventually(w.ResultChan()).Should(Receive(&event))

	return event
}

var _ = Describe("The Incidents of the apiserver in the MongoDB mode", func() {
	It("lists incidents and incidents/status in its group: cluster-scoped, with the verbs of a CRD", func() {
		resources, err := discovery.NewDiscoveryClientForConfigOrDie(incidentsAdmin).
			ServerResourcesForGroupVersion(v1alpha1.APIGroupVersion.String())
		Expect(err).NotTo(HaveOccurred())
		Expect(resources.APIResources).To(ConsistOf(
			HaveField("Name", "incidentreports"),
			And(HaveField("Name", "incidents"), HaveField("SingularName", "incident"), HaveField("Namespaced", false),
				HaveField("Kind", "Incident"), HaveField("Verbs", ConsistOf("create", "delete", "deletecollection",
					"get", "list", "patch", "update", "watch"))),
			And(HaveField("Name", "incidents/status"), HaveField("Namespaced", false), HaveField("Kind", "Incident"),
				HaveField("Verbs", ConsistOf("get", "patch", "update")))))
	})

	// In the CRD mode, the Incidents and the IncidentReports are custom resources of the kube-apiserver.
	It("serves no API group in the CRD mode", func(ctx SpecContext) {
		crdMode, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, apiservertesting.Options{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(crdMode.Stop)

		config, err := crdMode.ClientConfig(env, "apiserver-crd-mode-admin", "system:masters")
		Expect(err).NotTo(HaveOccurred())

		Eventually(ctx, func() ([]metav1.APIGroup, error) {
			groups, err := discovery.NewDiscoveryClientForConfigOrDie(config).ServerGroups()
			if err != nil {
				return nil, err
			}

			return groups.Groups, nil
		}).Should(BeEmpty())

		for _, resource := range []string{"incidents", "incidentreports"} {
			code, _ := get(ctx, config, groupVersionPath+"/"+resource, "")
			Expect(code).To(Equal(http.StatusNotFound), resource)
		}
	})

	It("creates an Incident with no status and the generation 1, and gets and lists it", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		incident := newIncident("create")
		incident.Labels = map[string]string{"example.com/pool": "training"}
		incident.Status.Drain = &v1alpha1.DrainStatus{RuleSet: "drain/all"}
		Expect(c.Create(ctx, incident)).To(Succeed())
		DeferCleanup(c.Delete, newIncident("create"))

		Expect(incident.UID).NotTo(BeEmpty())
		Expect(incident.ResourceVersion).NotTo(BeEmpty())
		Expect(incident.Generation).To(BeEquivalentTo(1))
		Expect(incident.Status).To(BeZero(), "a create cannot set the status")

		Expect(getIncident(ctx, c, "create")).To(And(HaveField("UID", incident.UID),
			HaveField("Spec", Equal(newIncident("create").Spec))))

		list := &v1alpha1.IncidentList{}
		Expect(c.List(ctx, list, client.MatchingLabels{"example.com/pool": "training"})).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", "create")))
		Expect(list.ResourceVersion).NotTo(BeEmpty())
	})

	It("keeps the sections and the conditions of two stages that apply the status with their own field managers",
		func(ctx SpecContext) {
			c := incidentsClient(incidentsAdmin)
			incident := createIncident(ctx, c, "two-stages")

			quarantined := v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined,
				metav1.ConditionTrue, v1alpha1.ReasonSucceeded, "Quarantined")
			applyStatus(ctx, c, incident, "quarantine", &v1alpha1.IncidentStatus{
				Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true},
				Conditions: []metav1.Condition{quarantined}})

			drained := v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained,
				metav1.ConditionFalse, v1alpha1.ReasonInProgress, "Draining")
			applyStatus(ctx, c, incident, "drainer", &v1alpha1.IncidentStatus{
				Drain: &v1alpha1.DrainStatus{RuleSet: "drain/all"}, Conditions: []metav1.Condition{drained}})

			stored := getIncident(ctx, c, "two-stages")
			Expect(stored.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
			Expect(stored.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
			Expect(stored.Status.Conditions).To(ConsistOf(
				HaveField("Type", v1alpha1.ConditionQuarantined),
				HaveField("Type", v1alpha1.ConditionDrained)))
			Expect(stored.ManagedFields).To(ContainElements(
				And(HaveField("Manager", "quarantine"), HaveField("Subresource", "status")),
				And(HaveField("Manager", "drainer"), HaveField("Subresource", "status"))))
			Expect(stored.Generation).To(BeEquivalentTo(1), "a write of the status keeps the generation")

			// The conditions are a list map by type, so an apply with no section removes only the fields of its field
			// manager.
			released := v1alpha1.StageCondition(stored, v1alpha1.ConditionQuarantined,
				metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, "Released")
			applyStatus(ctx, c, stored, "quarantine",
				&v1alpha1.IncidentStatus{Conditions: []metav1.Condition{released}})

			stored = getIncident(ctx, c, "two-stages")
			Expect(stored.Status.Quarantine).To(BeNil())
			Expect(stored.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("Reason", v1alpha1.ReasonUnquarantined))
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionDrained)).To(
				HaveField("Reason", v1alpha1.ReasonInProgress))
		})

	It("keeps the status at a write of the resource, and the spec at a write of the status, and increments the "+
		"generation only at a change of the spec", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		incident := createIncident(ctx, c, "generation")
		applyStatus(ctx, c, incident, "quarantine", &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}})

		incident = getIncident(ctx, c, "generation")
		incident.Spec.Incidents[0].Status = metav1.ConditionFalse
		incident.Status.Quarantine = nil
		Expect(c.Update(ctx, incident)).To(Succeed())
		Expect(incident.Generation).To(BeEquivalentTo(2))
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))

		incident.Labels = map[string]string{"example.com/pool": "inference"}
		Expect(c.Update(ctx, incident)).To(Succeed())
		Expect(incident.Generation).To(BeEquivalentTo(2), "a change of the metadata keeps the generation")

		incident.Spec.Incidents = nil
		incident.Status.Drain = &v1alpha1.DrainStatus{RuleSet: "drain/all"}
		Expect(c.Status().Update(ctx, incident)).To(Succeed())
		Expect(incident.Spec.Incidents).To(HaveLen(1), "a write of the status keeps the spec")
		Expect(incident.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
		Expect(incident.Generation).To(BeEquivalentTo(2))
	})

	// The CRD has the format date-time for the time of an entry. The apiserver decodes it as a metav1.Time.
	It("keeps the lastTransitionTime of each entry, and refuses a time that is not RFC 3339, as the CRD does",
		func(ctx SpecContext) {
			c := incidentsClient(incidentsAdmin)
			incident := newIncident("transition-time")
			opened := metav1.NewTime(time.Date(2026, time.December, 19, 10, 0, 0, 0, time.UTC))
			incident.Spec.Incidents[0].LastTransitionTime = &opened
			Expect(c.Create(ctx, incident)).To(Succeed())
			DeferCleanup(c.Delete, newIncident("transition-time"))

			Expect(getIncident(ctx, c, "transition-time").Spec.Incidents).To(ConsistOf(
				HaveField("LastTransitionTime.Time", BeTemporally("==", opened.Time))))

			body := `{"apiVersion": "` + v1alpha1.APIGroupVersion.String() + `", "kind": "Incident", ` +
				`"metadata": {"name": "bad-transition-time"}, "spec": {"incidents": [{"type": "NodeFailed", ` +
				`"status": "True", "lastTransitionTime": "yesterday"}]}}`
			err := groupClient(incidentsAdmin).Post().Resource("incidents").Body([]byte(body)).Do(ctx).Error()
			Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
		})

	It("refuses a change of the nodeUID, as the rule of the CRD does", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		incident := createIncident(ctx, c, "node-uid")

		incident.Spec.NodeUID = "another-uid"
		err := c.Update(ctx, incident)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("nodeUID is immutable")))
	})

	It("holds the deletion of an Incident with a finalizer, and increments its generation, until the finalizer goes",
		func(ctx SpecContext) {
			c := incidentsClient(incidentsAdmin)
			incident := createIncident(ctx, c, "finalizer")
			incident.Finalizers = []string{v1alpha1.QuarantineFinalizer}
			Expect(c.Update(ctx, incident)).To(Succeed())

			Expect(c.Delete(ctx, incident)).To(Succeed())
			deleted := getIncident(ctx, c, "finalizer")
			Expect(deleted.DeletionTimestamp).NotTo(BeNil())
			Expect(deleted.Generation).To(BeEquivalentTo(2))

			deleted.Finalizers = nil
			Expect(c.Update(ctx, deleted)).To(Succeed())
			Expect(apierrors.IsNotFound(c.Get(ctx, client.ObjectKey{Name: "finalizer"}, deleted))).To(BeTrue())
		})

	It("sends a watch the events of an Incident after the resourceVersion of the watch", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		incident := createIncident(ctx, c, "watch")
		start := incident.ResourceVersion

		patch := client.MergeFrom(incident.DeepCopy())
		incident.Labels = map[string]string{"example.com/pool": "training"}
		Expect(c.Patch(ctx, incident, patch)).To(Succeed())
		Expect(c.Delete(ctx, incident)).To(Succeed())

		w := watchFrom(ctx, c, "watch", start)

		event := nextEvent(w)
		Expect(event.Type).To(Equal(watch.Modified))
		Expect(event.Object).To(HaveField("ObjectMeta.Labels", HaveKeyWithValue("example.com/pool", "training")))

		event = nextEvent(w)
		Expect(event.Type).To(Equal(watch.Deleted))
		Expect(event.Object).To(HaveField("ObjectMeta.Name", "watch"))
	})

	// The cache serves this list from its snapshot. The storage reads an earlier revision only at a recorded time of
	// its state. Else a list at an earlier revision that the cache does not hold gets 410 Expired.
	It("serves a list at an exact earlier resourceVersion from the snapshot of the watch cache", func(ctx SpecContext) {
		c := incidentsClient(incidentsAdmin)
		incident := createIncident(ctx, c, "snapshot")
		start := incident.ResourceVersion

		patch := client.MergeFrom(incident.DeepCopy())
		incident.Labels = map[string]string{"write": "1"}
		Expect(c.Patch(ctx, incident, patch)).To(Succeed())

		list := &v1alpha1.IncidentList{}
		Expect(c.List(ctx, list, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: start,
			ResourceVersionMatch: metav1.ResourceVersionMatchExact}})).To(Succeed())
		Expect(list.ResourceVersion).To(Equal(start))
		Expect(list.Items).To(ContainElement(And(HaveField("ObjectMeta.Name", "snapshot"),
			HaveField("ObjectMeta.Labels", BeEmpty()))))
	})

	// Server-side apply and kubectl explain find the model of a kind by its extension x-kubernetes-group-version-kind.
	It("serves the OpenAPI v3 model of an Incident: the kind of its group, and the conditions as a list map by type",
		func(ctx SpecContext) {
			code, body := get(ctx, incidentsAdmin, "/openapi/v3/"+strings.TrimPrefix(groupVersionPath, "/"),
				"application/json")
			Expect(code).To(Equal(http.StatusOK), string(body))

			var document struct {
				Components struct {
					Schemas map[string]map[string]any `json:"schemas"`
				} `json:"components"`
			}
			Expect(json.Unmarshal(body, &document)).To(Succeed())
			Expect(document.Components.Schemas).To(HaveKeyWithValue(incidentSchema,
				HaveKeyWithValue("x-kubernetes-group-version-kind", ConsistOf(map[string]any{
					"group": v1alpha1.APIGroupName, "version": "v1alpha1", "kind": "Incident"}))))
			Expect(document.Components.Schemas).To(HaveKeyWithValue(incidentSchema+"Status",
				HaveKeyWithValue("properties", HaveKeyWithValue("conditions", And(
					HaveKeyWithValue("x-kubernetes-list-type", "map"),
					HaveKeyWithValue("x-kubernetes-list-map-keys", ConsistOf("type")))))))
		})

	It("serves the table of kubectl of a CRD with no printer column: the name and the age", func(ctx SpecContext) {
		createIncident(ctx, incidentsClient(incidentsAdmin), "table")

		code, body := get(ctx, incidentsAdmin, groupVersionPath+"/incidents/table", tableMediaType)
		Expect(code).To(Equal(http.StatusOK), string(body))

		result := table(body)
		Expect(result.ColumnDefinitions).To(HaveExactElements(HaveField("Name", "Name"), HaveField("Name", "Age")))
		Expect(result.Rows).To(ConsistOf(HaveField("Cells", HaveExactElements("table", Not(BeEmpty())))))
	})

	It("authorizes the users with a SubjectAccessReview of its group, not of the group of the CRD", func(ctx SpecContext) {
		createIncident(ctx, incidentsClient(incidentsAdmin), "rbac")

		for user, group := range map[string]string{"incidents-apiserver-reader": v1alpha1.APIGroupName,
			"incidents-crd-reader": v1alpha1.GroupVersion.Group} {
			bindReader(ctx, user, group)
		}

		incidents := &v1alpha1.IncidentList{}
		Expect(incidentsClient(userConfig(incidentsServer, "incidents-apiserver-reader")).List(ctx, incidents)).
			To(Succeed())
		Expect(incidents.Items).To(ContainElement(HaveField("Name", "rbac")))

		err := incidentsClient(userConfig(incidentsServer, "incidents-crd-reader")).List(ctx,
			&v1alpha1.IncidentList{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})
})

// bindReader binds a ClusterRole that reads the incidents of the API group to the user, and waits until the API server
// of envtest allows it. Thus the apiserver keeps no earlier refusal of the user. It deletes the objects at the end of
// the spec.
func bindReader(ctx context.Context, user, group string) {
	GinkgoHelper()

	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: user}, Rules: []rbacv1.PolicyRule{{
		APIGroups: []string{group}, Resources: []string{"incidents"}, Verbs: []string{"get", "list"}}}}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: user},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: user}},
	}

	for _, object := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(env.Client.Delete, object)
	}

	Eventually(ctx, func(g Gomega) {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{User: user,
			ResourceAttributes: &authorizationv1.ResourceAttributes{Group: group, Resource: "incidents", Verb: "list"}}}
		g.Expect(env.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue())
	}).Should(Succeed())
}
