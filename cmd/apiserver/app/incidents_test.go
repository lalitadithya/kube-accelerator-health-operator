package app_test

import (
	"context"
	"errors"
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
	authuser "k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// incidentControllerAccount is the service account, in the namespace default, that the flag of incidentsServer names.
const incidentControllerAccount = "incident-controller"

// incidentsClient returns a client of the Incidents in the group of the apiserver, for the user of config.
func incidentsClient(config *rest.Config) client.WithWatch {
	GinkgoHelper()

	watchClient, err := client.NewWithWatch(config, client.Options{Scheme: kubeclient.NewScheme(true)})
	Expect(err).NotTo(HaveOccurred())

	return watchClient
}

// apiServerClient returns a client of the Incidents as the loopback user of the apiserver: the writer APIServer.
func apiServerClient(config *rest.Config) client.WithWatch {
	GinkgoHelper()

	loopback := rest.CopyConfig(config)
	loopback.Impersonate = rest.ImpersonationConfig{
		UserName: authuser.APIServerUser,
		Groups:   []string{authuser.SystemPrivilegedGroup},
	}

	return incidentsClient(loopback)
}

// newIncident returns the Incident of the node as the incident service writes it: an open entry and the nodeMeta.
func newIncident(name string) *incidentv1alpha1.Incident {
	return &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.IncidentSpec{
			Incidents: []incidentv1alpha1.IncidentEntry{{
				Type:     incidentv1alpha1.IncidentTypeNodeFailed,
				Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: name},
				Impact:   []incidentv1alpha1.Impact{{Reason: "XidError79", Agent: "monitors/health-check"}},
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

// expectForbidden checks that err refuses a write of the spec with a Forbidden cause that has the message.
func expectForbidden(err error, message string) {
	GinkgoHelper()

	var status apierrors.APIStatus
	Expect(errors.As(err, &status)).To(BeTrue(), "%v", err)
	Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
	Expect(status.Status().Details.Causes).To(ContainElement(And(
		HaveField("Field", "spec"),
		HaveField("Type", metav1.CauseTypeForbidden),
		HaveField("Message", ContainSubstring(message)),
	)))
}

// resolvedSpec returns an apply as the incident controller sends it: the keys of the impact of the entry, and resolved.
func resolvedSpec(
	entryType incidentv1alpha1.IncidentType,
	impact incidentv1alpha1.Impact,
	resolved bool,
) *incidentv1alpha1.IncidentSpec {
	return &incidentv1alpha1.IncidentSpec{
		Incidents: []incidentv1alpha1.IncidentEntry{{
			Type: entryType,
			Impact: []incidentv1alpha1.Impact{{
				Entity:   impact.Entity,
				Reason:   impact.Reason,
				Agent:    impact.Agent,
				Resolved: resolved,
			}},
		}},
	}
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
	It("lists incidents and incidents/status in its group: cluster-scoped, with the verbs of a CRD", func() {
		resources, err := discovery.NewDiscoveryClientForConfigOrDie(incidentsAdmin).
			ServerResourcesForGroupVersion(incidentv1alpha1.APIGroupVersion.String())
		Expect(err).NotTo(HaveOccurred())
		Expect(resources.APIResources).To(ConsistOf(
			HaveField("Name", "incidentreports"),
			And(
				HaveField("Name", "incidents"),
				HaveField("SingularName", "incident"),
				HaveField("Namespaced", false),
				HaveField("Kind", "Incident"),
				HaveField("Verbs", ConsistOf("create", "delete", "deletecollection", "get", "list", "patch", "update", "watch")),
			),
			And(
				HaveField("Name", "incidents/status"),
				HaveField("Namespaced", false),
				HaveField("Kind", "Incident"),
				HaveField("Verbs", ConsistOf("get", "patch", "update")),
			),
		))
	})

	It("creates an Incident with no status and the generation 1, and gets and lists it", func(ctx SpecContext) {
		loopbackClient := apiServerClient(incidentsAdmin)
		incident := newIncident("create")
		incident.Labels = map[string]string{"example.com/pool": "training"}
		incident.Status.Drain = &incidentv1alpha1.DrainStatus{ObservedGeneration: 1}
		Expect(loopbackClient.Create(ctx, incident)).To(Succeed())
		DeferCleanup(loopbackClient.Delete, newIncident("create"))

		Expect(incident.UID).NotTo(BeEmpty())
		Expect(incident.ResourceVersion).NotTo(BeEmpty())
		Expect(incident.Generation).To(BeEquivalentTo(1))
		Expect(incident.Status).To(BeZero(), "a create cannot set the status")

		Expect(getIncident(ctx, loopbackClient, "create")).To(And(
			HaveField("UID", incident.UID),
			HaveField("Spec", Equal(newIncident("create").Spec)),
		))

		list := &incidentv1alpha1.IncidentList{}
		Expect(loopbackClient.List(ctx, list, client.MatchingLabels{"example.com/pool": "training"})).To(Succeed())
		Expect(list.Items).To(ConsistOf(HaveField("Name", "create")))
		Expect(list.ResourceVersion).NotTo(BeEmpty())
	})

	It("keeps the sections and the conditions of two stages that apply the status with their own field managers",
		func(ctx SpecContext) {
			adminClient := incidentsClient(incidentsAdmin)
			incident := createIncident(ctx, apiServerClient(incidentsAdmin), "two-stages")

			quarantined := incidentv1alpha1.StageCondition(
				incident,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Quarantined",
			)
			quarantineStatus := &incidentv1alpha1.IncidentStatus{
				Quarantine: &incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1},
				Conditions: []metav1.Condition{quarantined},
			}
			applyStatus(ctx, adminClient, incident, "quarantine", quarantineStatus)

			drained := incidentv1alpha1.StageCondition(
				incident,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining",
			)
			drainStatus := &incidentv1alpha1.IncidentStatus{
				Drain:      &incidentv1alpha1.DrainStatus{ObservedGeneration: 1},
				Conditions: []metav1.Condition{drained},
			}
			applyStatus(ctx, adminClient, incident, "drainer", drainStatus)

			stored := getIncident(ctx, adminClient, "two-stages")
			Expect(stored.Status.Quarantine).To(Equal(&incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1}))
			Expect(stored.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{ObservedGeneration: 1}))
			Expect(stored.Status.Conditions).To(ConsistOf(
				HaveField("Type", incidentv1alpha1.ConditionQuarantined),
				HaveField("Type", incidentv1alpha1.ConditionDrained),
			))
			Expect(stored.ManagedFields).To(ContainElements(
				And(HaveField("Manager", "quarantine"), HaveField("Subresource", "status")),
				And(HaveField("Manager", "drainer"), HaveField("Subresource", "status")),
			))
			Expect(stored.Generation).To(BeEquivalentTo(1), "a write of the status keeps the generation")

			released := incidentv1alpha1.StageCondition(
				stored,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonUnquarantined,
				"Released",
			)
			releasedStatus := &incidentv1alpha1.IncidentStatus{Conditions: []metav1.Condition{released}}
			applyStatus(ctx, adminClient, stored, "quarantine", releasedStatus)

			stored = getIncident(ctx, adminClient, "two-stages")
			Expect(stored.Status.Quarantine).To(BeNil())
			Expect(stored.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{ObservedGeneration: 1}))

			quarantinedCondition := meta.FindStatusCondition(stored.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
			Expect(quarantinedCondition).To(HaveField("Reason", incidentv1alpha1.ReasonUnquarantined))

			drainedCondition := meta.FindStatusCondition(stored.Status.Conditions, incidentv1alpha1.ConditionDrained)
			Expect(drainedCondition).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))
		},
	)

	It("keeps the status at a write of the resource, and the spec at a write of the status, and increments the "+
		"generation only at a change of the spec",
		func(ctx SpecContext) {
			loopbackClient := apiServerClient(incidentsAdmin)
			incident := createIncident(ctx, loopbackClient, "generation")
			quarantineStatus := &incidentv1alpha1.IncidentStatus{
				Quarantine: &incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1},
			}
			applyStatus(ctx, loopbackClient, incident, "quarantine", quarantineStatus)

			incident = getIncident(ctx, loopbackClient, "generation")
			incident.Spec.Incidents[0].Impact[0].Resolved = true
			incident.Status.Quarantine = nil
			Expect(loopbackClient.Update(ctx, incident)).To(Succeed())
			Expect(incident.Generation).To(BeEquivalentTo(2))
			Expect(incident.Status.Quarantine).To(Equal(&incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1}))

			incident.Labels = map[string]string{"example.com/pool": "inference"}
			Expect(loopbackClient.Update(ctx, incident)).To(Succeed())
			Expect(incident.Generation).To(BeEquivalentTo(2), "a change of the metadata keeps the generation")

			incident.Spec.Incidents = nil
			incident.Status.Drain = &incidentv1alpha1.DrainStatus{ObservedGeneration: 1}
			Expect(loopbackClient.Status().Update(ctx, incident)).To(Succeed())
			Expect(incident.Spec.Incidents).To(HaveLen(1), "a write of the status keeps the spec")
			Expect(incident.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{ObservedGeneration: 1}))
			Expect(incident.Generation).To(BeEquivalentTo(2))
		},
	)

	It("lets a user set and clear responsePaused of an Incident, and increments the generation at each change",
		func(ctx SpecContext) {
			createIncident(ctx, apiServerClient(incidentsAdmin), "paused")
			adminClient := incidentsClient(incidentsAdmin)
			incident := getIncident(ctx, adminClient, "paused")

			for _, paused := range []bool{true, false} {
				patch := client.MergeFrom(incident.DeepCopy())
				incident.Spec.ResponsePaused = paused
				Expect(adminClient.Patch(ctx, incident, patch)).To(Succeed())
				Expect(getIncident(ctx, adminClient, "paused").Spec.ResponsePaused).To(Equal(paused))
			}

			Expect(incident.Generation).To(BeEquivalentTo(3))
			Expect(incident.Spec).To(Equal(newIncident("paused").Spec))
		},
	)

	It("refuses each other write of the spec by a user: a create, and a change of a field other than responsePaused",
		func(ctx SpecContext) {
			adminClient := incidentsClient(incidentsAdmin)

			err := adminClient.Create(ctx, newIncident("user-create"))
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("only the API server creates an Incident")))

			incident := createIncident(ctx, apiServerClient(incidentsAdmin), "user-change")
			incident.Spec.ResponsePaused = true
			incident.Spec.Incidents[0].Impact[0].Resolved = true

			err = adminClient.Update(ctx, incident)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("a user changes only responsePaused")))
			Expect(getIncident(ctx, adminClient, "user-change").Spec).To(Equal(newIncident("user-change").Spec))
		},
	)

	It("lets the identity of --incident-controller-service-account only resolve an open impact with validation "+
		"tests, also again with no change, and add a copy with its agent, and refuses with Forbidden each other "+
		"change of it, and a resolution by a user",
		func(ctx SpecContext) {
			gpu := incidentv1alpha1.Impact{
				Entity:          "gpu/GPU-0",
				Reason:          "GpuXidError",
				Agent:           "monitors/gpu-monitor",
				ValidationTests: []string{"dcgm-diag"},
				RecoveryLadder:  []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
			}
			deviceEntry := incidentv1alpha1.IncidentEntry{
				Type:   incidentv1alpha1.IncidentTypeDeviceFailed,
				Impact: []incidentv1alpha1.Impact{gpu},
			}
			incident := newIncident("auto-resolve")
			incident.Spec.Incidents = append(incident.Spec.Incidents, deviceEntry)
			Expect(apiServerClient(incidentsAdmin).Create(ctx, incident)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(incidentsClient(incidentsAdmin).Delete(ctx, incident))).To(Succeed())
			})

			controllerUser := "system:serviceaccount:" + metav1.NamespaceDefault + ":" + incidentControllerAccount
			config, err := incidentsServer.AdminConfig(ctx, env, controllerUser)
			Expect(err).NotTo(HaveOccurred())

			controllerClient := incidentsClient(config)
			nodeImpact := incident.Spec.Incidents[0].Impact[0]

			_, err = kubeclient.ApplySpec(
				ctx,
				incidentsClient(incidentsAdmin),
				incident,
				resolvedSpec(incidentv1alpha1.IncidentTypeDeviceFailed, gpu, true),
				"kubectl",
				true,
			)
			expectForbidden(err, "a user changes only responsePaused")

			_, err = kubeclient.ApplySpec(
				ctx,
				controllerClient,
				incident,
				resolvedSpec(incidentv1alpha1.IncidentTypeNodeFailed, nodeImpact, true),
				incidentcontroller.Name,
				true,
			)
			expectForbidden(err, "the incident controller only adds copies with its agent")

			pausePatch := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"responsePaused":true}}`))
			err = controllerClient.Patch(ctx, incident.DeepCopy(), pausePatch)
			expectForbidden(err, "the incident controller only adds copies with its agent")

			_, err = kubeclient.ApplySpec(
				ctx,
				controllerClient,
				incident,
				resolvedSpec(incidentv1alpha1.IncidentTypeDeviceFailed, gpu, true),
				incidentcontroller.Name,
				true,
			)
			Expect(err).NotTo(HaveOccurred())

			want := incident.Spec.DeepCopy()
			want.Incidents[1].Impact[0].Resolved = true

			resolved := getIncident(ctx, controllerClient, "auto-resolve")
			Expect(resolved.Spec).To(Equal(*want))
			Expect(resolved.Generation).To(Equal(incident.Generation + 1))
			Expect(resolved.ManagedFields).To(ContainElement(And(
				HaveField("Manager", incidentcontroller.Name),
				HaveField("Operation", metav1.ManagedFieldsOperationApply),
			)))

			_, err = kubeclient.ApplySpec(
				ctx,
				controllerClient,
				resolved,
				resolvedSpec(incidentv1alpha1.IncidentTypeDeviceFailed, gpu, true),
				incidentcontroller.Name,
				true,
			)
			Expect(err).NotTo(HaveOccurred())

			again := getIncident(ctx, controllerClient, "auto-resolve")
			Expect(again.Spec).To(Equal(*want))
			Expect(again.Generation).To(Equal(resolved.Generation))

			_, err = kubeclient.ApplySpec(
				ctx,
				controllerClient,
				again,
				resolvedSpec(incidentv1alpha1.IncidentTypeDeviceFailed, gpu, false),
				incidentcontroller.Name,
				true,
			)
			expectForbidden(err, "the incident controller only adds copies with its agent")
			Expect(getIncident(ctx, controllerClient, "auto-resolve").Spec).To(Equal(*want))

			copied := incidentv1alpha1.Impact{
				Entity:         gpu.Entity,
				Reason:         gpu.Reason,
				Agent:          metav1.NamespaceDefault + "/" + incidentControllerAccount,
				RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
			}
			escalationSpec := &incidentv1alpha1.IncidentSpec{
				Incidents: []incidentv1alpha1.IncidentEntry{{
					Type:   incidentv1alpha1.IncidentTypeNodeFailed,
					Impact: []incidentv1alpha1.Impact{copied},
				}},
			}
			_, err = kubeclient.ApplySpec(ctx, controllerClient, again, escalationSpec, "escalation", true)
			Expect(err).NotTo(HaveOccurred())

			want.Incidents[0].Impact = append(want.Incidents[0].Impact, copied)
			Expect(getIncident(ctx, controllerClient, "auto-resolve").Spec).To(Equal(*want))
		},
	)

	It("holds the deletion of an Incident with a finalizer, and increments its generation, until the finalizer goes",
		func(ctx SpecContext) {
			adminClient := incidentsClient(incidentsAdmin)
			incident := createIncident(ctx, apiServerClient(incidentsAdmin), "finalizer")
			incident.Finalizers = []string{incidentv1alpha1.NodeConditionsFinalizer}
			Expect(adminClient.Update(ctx, incident)).To(Succeed())

			Expect(adminClient.Delete(ctx, incident)).To(Succeed())
			deleted := getIncident(ctx, adminClient, "finalizer")
			Expect(deleted.DeletionTimestamp).NotTo(BeNil())
			Expect(deleted.Generation).To(BeEquivalentTo(2))

			deleted.Finalizers = nil
			Expect(adminClient.Update(ctx, deleted)).To(Succeed())
			Expect(apierrors.IsNotFound(adminClient.Get(ctx, client.ObjectKey{Name: "finalizer"}, deleted))).To(BeTrue())
		},
	)

	It("sends a watch the events of an Incident after the resourceVersion of the watch", func(ctx SpecContext) {
		loopbackClient := apiServerClient(incidentsAdmin)
		incident := createIncident(ctx, loopbackClient, "watch")
		start := incident.ResourceVersion

		patch := client.MergeFrom(incident.DeepCopy())
		incident.Labels = map[string]string{"example.com/pool": "training"}
		Expect(loopbackClient.Patch(ctx, incident, patch)).To(Succeed())
		Expect(loopbackClient.Delete(ctx, incident)).To(Succeed())

		watcher := watchFrom(ctx, loopbackClient, "watch", start)

		event := nextEvent(watcher)
		Expect(event.Type).To(Equal(watch.Modified))
		Expect(event.Object).To(HaveField("ObjectMeta.Labels", HaveKeyWithValue("example.com/pool", "training")))

		event = nextEvent(watcher)
		Expect(event.Type).To(Equal(watch.Deleted))
		Expect(event.Object).To(HaveField("ObjectMeta.Name", "watch"))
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
