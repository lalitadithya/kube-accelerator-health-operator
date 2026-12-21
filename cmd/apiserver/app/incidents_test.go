package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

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
	authuser "k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentcontroller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// incidentSchema is the name of the OpenAPI model of an Incident: the model names of the Go types of the CRDs.
const incidentSchema = "io.x-k8s.node.accelerator-health.v1alpha1.Incident"

// incidentControllerAccount is the service account, in the namespace default, that the flag of incidentsServer names.
const incidentControllerAccount = "incident-controller"

// incidentsClient returns a client of the Incidents in the group of the apiserver, for the user of config.
func incidentsClient(config *rest.Config) client.WithWatch {
	GinkgoHelper()

	c, err := client.NewWithWatch(config, client.Options{Scheme: kubeclient.NewScheme(true)})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// apiServerClient returns a client of the Incidents as the loopback user of the apiserver: the writer APIServer.
func apiServerClient(config *rest.Config) client.WithWatch {
	GinkgoHelper()

	loopback := rest.CopyConfig(config)
	loopback.Impersonate = rest.ImpersonationConfig{UserName: authuser.APIServerUser,
		Groups: []string{authuser.SystemPrivilegedGroup}}

	return incidentsClient(loopback)
}

// newIncident returns the Incident of the node as the incident service writes it: an open failure and the nodeMeta.
func newIncident(name string) *v1alpha1.Incident {
	return &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{
			Incidents: []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeNodeFailed,
				Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: name},
				Impact:   []v1alpha1.Impact{{Reason: "system:serviceaccount:monitors:health-check/XidError79"}}}},
			NodeMeta: &v1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")},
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

// expectForbidden checks that err refuses a write of the spec with a Forbidden cause that has the message.
func expectForbidden(err error, message string) {
	GinkgoHelper()

	var status apierrors.APIStatus
	Expect(errors.As(err, &status)).To(BeTrue(), "%v", err)
	Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
	Expect(status.Status().Details.Causes).To(ContainElement(And(HaveField("Field", "spec"),
		HaveField("Type", metav1.CauseTypeForbidden), HaveField("Message", ContainSubstring(message)))))
}

// resolvedSpec returns an apply as the incident controller sends it: the keys of the impact of the entry, and resolved.
func resolvedSpec(entryType v1alpha1.IncidentType, impact v1alpha1.Impact, resolved bool) *v1alpha1.IncidentSpec {
	return &v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{{Type: entryType,
		Impact: []v1alpha1.Impact{{Entity: impact.Entity, Reason: impact.Reason, Resolved: resolved}}}}}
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
		c := apiServerClient(incidentsAdmin)
		incident := newIncident("create")
		incident.Labels = map[string]string{"example.com/pool": "training"}
		incident.Status.Drain = &v1alpha1.DrainStatus{ObservedGeneration: 1}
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
			incident := createIncident(ctx, apiServerClient(incidentsAdmin), "two-stages")

			quarantined := v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined,
				metav1.ConditionTrue, v1alpha1.ReasonSucceeded, "Quarantined")
			applyStatus(ctx, c, incident, "quarantine", &v1alpha1.IncidentStatus{
				Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1},
				Conditions: []metav1.Condition{quarantined}})

			drained := v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained,
				metav1.ConditionFalse, v1alpha1.ReasonInProgress, "Draining")
			applyStatus(ctx, c, incident, "drainer", &v1alpha1.IncidentStatus{
				Drain: &v1alpha1.DrainStatus{ObservedGeneration: 1}, Conditions: []metav1.Condition{drained}})

			stored := getIncident(ctx, c, "two-stages")
			Expect(stored.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{ObservedGeneration: 1}))
			Expect(stored.Status.Drain).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: 1}))
			Expect(stored.Status.Conditions).To(ConsistOf(
				HaveField("Type", v1alpha1.ConditionQuarantined),
				HaveField("Type", v1alpha1.ConditionDrained)))
			Expect(stored.ManagedFields).To(ContainElements(
				And(HaveField("Manager", "quarantine"), HaveField("Subresource", "status")),
				And(HaveField("Manager", "drainer"), HaveField("Subresource", "status"))))
			Expect(stored.Generation).To(BeEquivalentTo(1), "a write of the status keeps the generation")

			released := v1alpha1.StageCondition(stored, v1alpha1.ConditionQuarantined,
				metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, "Released")
			applyStatus(ctx, c, stored, "quarantine",
				&v1alpha1.IncidentStatus{Conditions: []metav1.Condition{released}})

			stored = getIncident(ctx, c, "two-stages")
			Expect(stored.Status.Quarantine).To(BeNil())
			Expect(stored.Status.Drain).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: 1}))
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("Reason", v1alpha1.ReasonUnquarantined))
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionDrained)).To(
				HaveField("Reason", v1alpha1.ReasonInProgress))
		})

	It("keeps the status at a write of the resource, and the spec at a write of the status, and increments the "+
		"generation only at a change of the spec", func(ctx SpecContext) {
		c := apiServerClient(incidentsAdmin)
		incident := createIncident(ctx, c, "generation")
		applyStatus(ctx, c, incident, "quarantine", &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}})

		incident = getIncident(ctx, c, "generation")
		incident.Spec.Incidents[0].Impact[0].Resolved = true
		incident.Status.Quarantine = nil
		Expect(c.Update(ctx, incident)).To(Succeed())
		Expect(incident.Generation).To(BeEquivalentTo(2))
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{ObservedGeneration: 1}))

		incident.Labels = map[string]string{"example.com/pool": "inference"}
		Expect(c.Update(ctx, incident)).To(Succeed())
		Expect(incident.Generation).To(BeEquivalentTo(2), "a change of the metadata keeps the generation")

		incident.Spec.Incidents = nil
		incident.Status.Drain = &v1alpha1.DrainStatus{ObservedGeneration: 1}
		Expect(c.Status().Update(ctx, incident)).To(Succeed())
		Expect(incident.Spec.Incidents).To(HaveLen(1), "a write of the status keeps the spec")
		Expect(incident.Status.Drain).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: 1}))
		Expect(incident.Generation).To(BeEquivalentTo(2))
	})

	It("refuses a change of the nodeMeta, also by the API server", func(ctx SpecContext) {
		c := apiServerClient(incidentsAdmin)
		incident := createIncident(ctx, c, "node-meta")

		incident.Spec.NodeMeta.UID = "another-uid"
		err := c.Update(ctx, incident)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("nodeMeta is immutable once set")))
	})

	It("lets a user set and clear responsePaused of an Incident, and increments the generation at each change",
		func(ctx SpecContext) {
			createIncident(ctx, apiServerClient(incidentsAdmin), "paused")
			c := incidentsClient(incidentsAdmin)
			incident := getIncident(ctx, c, "paused")

			for _, paused := range []bool{true, false} {
				patch := client.MergeFrom(incident.DeepCopy())
				incident.Spec.ResponsePaused = paused
				Expect(c.Patch(ctx, incident, patch)).To(Succeed())
				Expect(getIncident(ctx, c, "paused").Spec.ResponsePaused).To(Equal(paused))
			}

			Expect(incident.Generation).To(BeEquivalentTo(3))
			Expect(incident.Spec).To(Equal(newIncident("paused").Spec))
		})

	It("refuses each other write of the spec by a user: a create, and a change of a field other than responsePaused",
		func(ctx SpecContext) {
			c := incidentsClient(incidentsAdmin)

			err := c.Create(ctx, newIncident("user-create"))
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("only the API server creates an Incident")))

			incident := createIncident(ctx, apiServerClient(incidentsAdmin), "user-change")
			incident.Spec.ResponsePaused = true
			incident.Spec.Incidents[0].Impact[0].Resolved = true

			err = c.Update(ctx, incident)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("a user changes only responsePaused")))
			Expect(getIncident(ctx, c, "user-change").Spec).To(Equal(newIncident("user-change").Spec))
		})

	It("lets the identity of --incident-controller-service-account only resolve an open impact with "+
		"autoResolveOnValidation, and refuses with Forbidden each other change of it, and a resolution by a user",
		func(ctx SpecContext) {
			gpu := v1alpha1.Impact{Entity: "gpu/GPU-0", AutoResolveOnValidation: true,
				Reason:         "system:serviceaccount:monitors:gpu-monitor/GpuXidError",
				RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}}}
			incident := newIncident("auto-resolve")
			incident.Spec.Incidents = append(incident.Spec.Incidents, v1alpha1.IncidentEntry{
				Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{gpu}})
			Expect(apiServerClient(incidentsAdmin).Create(ctx, incident)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(incidentsClient(incidentsAdmin).Delete(ctx, incident))).To(Succeed())
			})

			config, err := incidentsServer.AdminConfig(ctx, env,
				"system:serviceaccount:"+metav1.NamespaceDefault+":"+incidentControllerAccount)
			Expect(err).NotTo(HaveOccurred())

			controller := incidentsClient(config)
			node := incident.Spec.Incidents[0].Impact[0]

			_, err = kubeclient.ApplySpec(ctx, incidentsClient(incidentsAdmin), incident,
				resolvedSpec(v1alpha1.IncidentTypeDeviceFailed, gpu, true), "kubectl", true)
			expectForbidden(err, "a user changes only responsePaused")

			_, err = kubeclient.ApplySpec(ctx, controller, incident,
				resolvedSpec(v1alpha1.IncidentTypeNodeFailed, node, true), incidentcontroller.Name, true)
			expectForbidden(err, "the incident controller changes only resolved from false to true")

			expectForbidden(controller.Patch(ctx, incident.DeepCopy(), client.RawPatch(types.MergePatchType,
				[]byte(`{"spec":{"responsePaused":true}}`))), "the incident controller changes only resolved")

			_, err = kubeclient.ApplySpec(ctx, controller, incident,
				resolvedSpec(v1alpha1.IncidentTypeDeviceFailed, gpu, true), incidentcontroller.Name, true)
			Expect(err).NotTo(HaveOccurred())

			want := incident.Spec.DeepCopy()
			want.Incidents[1].Impact[0].Resolved = true

			resolved := getIncident(ctx, controller, "auto-resolve")
			Expect(resolved.Spec).To(Equal(*want))
			Expect(resolved.Generation).To(Equal(incident.Generation + 1))
			Expect(resolved.ManagedFields).To(ContainElement(And(HaveField("Manager", incidentcontroller.Name),
				HaveField("Operation", metav1.ManagedFieldsOperationApply))))

			_, err = kubeclient.ApplySpec(ctx, controller, resolved,
				resolvedSpec(v1alpha1.IncidentTypeDeviceFailed, gpu, false), incidentcontroller.Name, true)
			expectForbidden(err, "the incident controller changes only resolved from false to true")
			Expect(getIncident(ctx, controller, "auto-resolve").Spec).To(Equal(*want))
		})

	It("holds the deletion of an Incident with a finalizer, and increments its generation, until the finalizer goes",
		func(ctx SpecContext) {
			c := incidentsClient(incidentsAdmin)
			incident := createIncident(ctx, apiServerClient(incidentsAdmin), "finalizer")
			incident.Finalizers = []string{v1alpha1.NodeConditionsFinalizer}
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
		c := apiServerClient(incidentsAdmin)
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

	It("serves a list at an exact earlier resourceVersion from the snapshot of the watch cache", func(ctx SpecContext) {
		c := apiServerClient(incidentsAdmin)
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

	It("serves the OpenAPI v3 model of an Incident: the kind of its group, the conditions as a list map by type, "+
		"and the impacts of an entry as a list map by entity and reason, the keys of an apply",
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
			Expect(document.Components.Schemas).To(HaveKeyWithValue(incidentSchema+"Entry",
				HaveKeyWithValue("properties", HaveKeyWithValue("impact", And(
					HaveKeyWithValue("x-kubernetes-list-type", "map"),
					HaveKeyWithValue("x-kubernetes-list-map-keys", HaveExactElements("entity", "reason")))))))
		})

	It("serves the table of kubectl of a CRD with no printer column: the name and the age", func(ctx SpecContext) {
		createIncident(ctx, apiServerClient(incidentsAdmin), "table")

		code, body := get(ctx, incidentsAdmin, groupVersionPath+"/incidents/table", tableMediaType)
		Expect(code).To(Equal(http.StatusOK), string(body))

		result := table(body)
		Expect(result.ColumnDefinitions).To(HaveExactElements(HaveField("Name", "Name"), HaveField("Name", "Age")))
		Expect(result.Rows).To(ConsistOf(HaveField("Cells", HaveExactElements("table", Not(BeEmpty())))))
	})

	It("authorizes the users with a SubjectAccessReview of its group, not of the group of the CRD",
		func(ctx SpecContext) {
			createIncident(ctx, apiServerClient(incidentsAdmin), "rbac")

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

// bindReader binds a ClusterRole that reads the incidents of group to user, and waits until envtest allows it.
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
