package stage

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// The specs of the records of the stages in the status of an Incident, and of the reads of a cache that lags them.

// The field managers of the stages, as their controllers name them.
const (
	quarantineStage   = "quarantine"
	drainStage        = "drainer"
	revalidationStage = "revalidation"
)

// createIncident creates an Incident with an open failure, and deletes it when the spec ends.
func createIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{{
			Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, Message: "XID 48",
		}}},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(Succeed())
	})

	return incident
}

func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// quarantined returns the condition Quarantined of a quarantine that holds.
func quarantined(incident *v1alpha1.Incident) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded, "Quarantined")
}

// keepAll keeps each field of an Incident, as a cache with no transform does.
func keepAll(incident *v1alpha1.Incident) *v1alpha1.Incident {
	return incident
}

var _ = Describe("The record of a stage", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_view_changed_test.go: TestNodeStoreLoop_CancelLosesToAnotherSection_RecordsAfterTheRequeue
	// The quarantine stage no longer cancels a quarantine, so the spec records the release in place of the cancel.
	It("records the release of a quarantine over a record of another stage that came after the read of the pass",
		func(ctx context.Context) {
			// The record of a stage is a server-side apply of its own section, with no resourceVersion. Thus it does
			// not conflict with the record of another stage, and both stay.
			read := createIncident(ctx, "view-changed")
			_, err := Record(ctx, env.Client, read, quarantineStage,
				&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}}, quarantined(read))
			Expect(err).NotTo(HaveOccurred())
			read = getIncident(ctx, read.Name)

			drained := getIncident(ctx, read.Name)
			_, err = Record(ctx, env.Client, drained, drainStage,
				&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{RuleSet: "drain/all"}},
				v1alpha1.StageCondition(drained, v1alpha1.ConditionDrained, metav1.ConditionFalse,
					v1alpha1.ReasonInProgress, "Draining"))
			Expect(err).NotTo(HaveOccurred())

			_, err = Record(ctx, env.Client, read, quarantineStage, &v1alpha1.IncidentStatus{},
				v1alpha1.StageCondition(read, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
					v1alpha1.ReasonUnquarantined, "The failures of the node are resolved"))
			Expect(err).NotTo(HaveOccurred())

			incident := getIncident(ctx, read.Name)
			Expect(incident.Status.Quarantine).To(BeNil())
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("Reason", v1alpha1.ReasonUnquarantined))
			Expect(incident.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionDrained)).To(
				HaveField("Reason", v1alpha1.ReasonInProgress))
		})

	// A quarantine whose rules apply nothing to the node holds the node with an empty section. The section must stay,
	// so the next pass sees a quarantine, and not a node with no quarantine.
	It("keeps an empty quarantine section, and removes it at the release", func(ctx context.Context) {
		incident := createIncident(ctx, "empty-quarantine")

		_, err := Record(ctx, env.Client, incident, quarantineStage,
			&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{}},
			v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded, "Quarantined, with no change to the node"))
		Expect(err).NotTo(HaveOccurred())

		incident = getIncident(ctx, incident.Name)
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{}))

		_, err = Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{},
			v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
				v1alpha1.ReasonUnquarantined, "Released"))
		Expect(err).NotTo(HaveOccurred())
		Expect(getIncident(ctx, incident.Name).Status.Quarantine).To(BeNil())
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestMergeQuarantineValidationHealthEventAnnotation_Concatenates
	It("records the tests of a revalidation with no condition, and then with the condition of the stage",
		func(ctx context.Context) {
			incident := createIncident(ctx, "revalidation-tests")
			tests := &v1alpha1.RevalidationStatus{Tests: []string{"dcgm-diag-test"}}

			_, err := Record(ctx, env.Client, incident, revalidationStage,
				&v1alpha1.IncidentStatus{Revalidation: tests}, metav1.Condition{})
			Expect(err).NotTo(HaveOccurred())

			incident = getIncident(ctx, incident.Name)
			Expect(incident.Status.Revalidation).To(Equal(tests))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)).To(BeNil())

			stopped := v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, metav1.ConditionFalse,
				v1alpha1.ReasonSkipped, "The failures of the node were resolved before their repair")
			_, err = Record(ctx, env.Client, incident, revalidationStage,
				&v1alpha1.IncidentStatus{Revalidation: incident.Status.Revalidation}, stopped)
			Expect(err).NotTo(HaveOccurred())

			incident = getIncident(ctx, incident.Name)
			Expect(incident.Status.Revalidation).To(Equal(tests))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)).To(
				HaveField("Reason", v1alpha1.ReasonSkipped))
		})

	It("fails on an Incident that is gone, and creates none", func(ctx context.Context) {
		incident := createIncident(ctx, "record-gone")
		Expect(env.Client.Delete(ctx, incident)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), &v1alpha1.Incident{}))
		}).Should(BeTrue())

		_, err := Record(ctx, env.Client, incident, quarantineStage,
			&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}}, quarantined(incident))
		Expect(err).To(HaveOccurred())
		Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident),
			&v1alpha1.Incident{}))).To(BeTrue())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NoEvidence_NeverReleases/object deleted and a new object written
	// BUG: Record says that the UID of its apply makes it fail on another object with the same name. The API server
	// does not check the UID of a server-side apply of the status. Thus the record for a deleted Incident goes to the
	// new Incident with its name. Needed: a UID check that the API server does, such as a JSON patch with a test of
	// /metadata/uid.
	PIt("does not record a stage of an Incident in another Incident that has its name", func(ctx context.Context) {
		earlier := createIncident(ctx, "written-again")
		Expect(env.Client.Delete(ctx, earlier)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(earlier), &v1alpha1.Incident{}))
		}).Should(BeTrue())
		createIncident(ctx, earlier.Name)

		_, err := Record(ctx, env.Client, earlier, quarantineStage, &v1alpha1.IncidentStatus{},
			v1alpha1.StageCondition(earlier, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
				v1alpha1.ReasonUnquarantined, "Released"))

		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(getIncident(ctx, earlier.Name).Status.Conditions).To(BeEmpty())
	})

	// The format of the controllers: a write has no retry loop. It returns its error at once, and the rate limiter of
	// the controller runs the pass again.
	It("returns a failed record at once, and the next record of the stage goes on", func(ctx context.Context) {
		incident := createIncident(ctx, "refused-record")
		allow := denyStatusUpdates(ctx, incident.Name)

		condition := v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, metav1.ConditionFalse,
			v1alpha1.ReasonInProgress, "Draining")
		_, err := Record(ctx, env.Client, incident, drainStage,
			&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{RuleSet: "drain/all"}}, condition)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "error: %v", err)

		allow(ctx)
		_, err = Record(ctx, env.Client, incident, drainStage,
			&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{RuleSet: "drain/all"}}, condition)
		Expect(err).NotTo(HaveOccurred())
		Expect(getIncident(ctx, incident.Name).Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
	})
})

// startCache returns a cache of the API server that runs until stop, or until the spec ends.
func startCache() (c cache.Cache, stop func()) {
	GinkgoHelper()

	c, err := cache.New(env.Config, cache.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- c.Start(cacheCtx)
	}()

	stop = func() {
		cancel()
		Eventually(done).Should(Receive(Not(HaveOccurred())))
	}
	DeferCleanup(cancel)

	return c, stop
}

// cachedClient returns a client that reads the Incidents from c, as the client of a manager does, and writes them to
// the API server.
func cachedClient(c cache.Cache) client.Client {
	GinkgoHelper()

	cl, err := client.New(env.Config, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: c}})
	Expect(err).NotTo(HaveOccurred())

	return cl
}

// cachedVersion returns the resourceVersion of the Incident named name in c, or "" when c does not have it.
func cachedVersion(ctx context.Context, g Gomega, c cache.Cache, name string) string {
	incident := &v1alpha1.Incident{}

	err := c.Get(ctx, client.ObjectKey{Name: name}, incident)
	if client.IgnoreNotFound(err) != nil {
		g.Expect(err).NotTo(HaveOccurred())
	}

	return incident.ResourceVersion
}

// frozenCache returns a cache that has the Incident named name as the API server has it now, and then stops. A stopped
// cache still serves its objects, so it lags each later change, as a cache does before it gets the event.
func frozenCache(ctx context.Context, name string) cache.Cache {
	GinkgoHelper()

	frozen, stop := startCache()
	Eventually(func(g Gomega) {
		g.Expect(cachedVersion(ctx, g, frozen, name)).To(Equal(getIncident(ctx, name).ResourceVersion))
	}).Should(Succeed())
	stop()

	return frozen
}

// read reads the Incident named name as the pass of a stage does: from the cache of c, with the reply of the last
// write of the stage while the cache lags it. It returns nil when the cache has no such Incident.
func read(ctx context.Context, c client.Client, writes *LastWrites, name string) (*v1alpha1.Incident, error) {
	incident := &v1alpha1.Incident{}
	if err := c.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
		if apierrors.IsNotFound(err) {
			writes.Forget(name)

			return nil, nil
		}

		return nil, err
	}

	return writes.Latest(incident), nil
}

// record records the quarantine of the stage, and keeps the reply in writes, as the quarantine stage does.
func record(ctx context.Context, c client.Client, writes *LastWrites, incident *v1alpha1.Incident,
	q *v1alpha1.QuarantineStatus) {
	GinkgoHelper()

	reply, err := Record(ctx, c, incident, quarantineStage, &v1alpha1.IncidentStatus{Quarantine: q},
		quarantined(incident))
	Expect(err).NotTo(HaveOccurred())
	Expect(writes.Remember(reply)).To(Succeed())
}

var _ = Describe("The reads of a stage, with the replies of its last writes", func() {
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore_test.go: TestView_CacheLagsOwnWrite_ShowsTheWrite
	// The write of another controller can queue a pass before the cache has the write of the stage. Without the reply,
	// the quarantine stage then sees no record, takes its own cordon for a cordon of someone else, and never lifts it.
	It("returns the reply of the last write of its stage while the cache holds an older version",
		func(ctx context.Context) {
			createIncident(ctx, "read-lag")
			c := cachedClient(frozenCache(ctx, "read-lag"))
			writes := NewLastWrites(keepAll)

			incident, err := read(ctx, c, writes, "read-lag")
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Status.Quarantine).To(BeNil())
			record(ctx, c, writes, incident, &v1alpha1.QuarantineStatus{Cordoned: true})

			incident, err = read(ctx, c, writes, "read-lag")
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
			Expect(incident.ResourceVersion).To(Equal(getIncident(ctx, "read-lag").ResourceVersion))
		})

	It("keeps a reply in the form of the Incidents of the cache of the stage", func(ctx context.Context) {
		created := createIncident(ctx, "read-form")
		c := cachedClient(frozenCache(ctx, "read-form"))
		writes := NewLastWrites(func(incident *v1alpha1.Incident) *v1alpha1.Incident {
			kept := CachedIncident(incident)
			kept.Status.Quarantine = incident.Status.Quarantine

			return kept
		})

		record(ctx, c, writes, created, &v1alpha1.QuarantineStatus{Cordoned: true})

		incident, err := read(ctx, c, writes, "read-form")
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
		Expect(incident.Spec.Incidents).To(BeEmpty(), "the form of the cache has no failures")
		Expect(incident.ManagedFields).To(BeEmpty())
	})

	It("reads the cache when the cache has a later write of another writer", func(ctx context.Context) {
		createIncident(ctx, "read-later")
		running, _ := startCache()
		c := cachedClient(running)
		writes := NewLastWrites(keepAll)

		record(ctx, c, writes, getIncident(ctx, "read-later"), &v1alpha1.QuarantineStatus{Cordoned: true})

		drained := getIncident(ctx, "read-later")
		_, err := Record(ctx, env.Client, drained, drainStage,
			&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{RuleSet: "drain/all"}},
			v1alpha1.StageCondition(drained, v1alpha1.ConditionDrained, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "Draining"))
		Expect(err).NotTo(HaveOccurred())

		Eventually(func(g Gomega) {
			incident, err := read(ctx, c, writes, "read-later")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
			g.Expect(incident.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
		}).Should(Succeed())
	})

	It("reads the cache for a new Incident with the name of its last write, and returns no Incident for one that is gone",
		func(ctx context.Context) {
			createIncident(ctx, "read-replaced")
			running, _ := startCache()
			c := cachedClient(running)
			writes := NewLastWrites(keepAll)

			earlier := getIncident(ctx, "read-replaced")
			record(ctx, c, writes, earlier, &v1alpha1.QuarantineStatus{Cordoned: true})

			Expect(env.Client.Delete(ctx, earlier)).To(Succeed())
			Eventually(func(g Gomega) {
				incident, err := read(ctx, c, writes, "read-replaced")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident).To(BeNil())
			}).Should(Succeed())

			record(ctx, c, writes, createIncident(ctx, "read-replaced"), &v1alpha1.QuarantineStatus{})
			replacement := getIncident(ctx, "read-replaced")
			Expect(env.Client.Delete(ctx, replacement)).To(Succeed())
			again := createIncident(ctx, "read-replaced")

			Eventually(func(g Gomega) {
				incident, err := read(ctx, c, writes, "read-replaced")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident).NotTo(BeNil())
				g.Expect(incident.UID).To(Equal(again.UID))
				g.Expect(incident.Status.Quarantine).To(BeNil())
			}).Should(Succeed())
		})
})

// traceparent is a W3C trace context of a sampled span.
const traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"

var _ = Describe("The part of an Incident that each cache keeps", func() {
	It("keeps the identity, the generation, the deletion time, the trace context and all the conditions, and "+
		"nothing else", func() {
		deleted := metav1.NewTime(time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC))
		conditions := []metav1.Condition{
			{Type: v1alpha1.ConditionQuarantined, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonSucceeded},
			{Type: v1alpha1.ConditionDrained, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonInProgress},
		}
		incident := &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "uid-a", ResourceVersion: "7", Generation: 3,
				DeletionTimestamp: &deleted, CreationTimestamp: deleted, Finalizers: []string{"a", "b"},
				Labels: map[string]string{"a": "b"}, Annotations: map[string]string{"c": "d",
					tracing.Annotation: traceparent},
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "quarantine"}}},
			Spec: v1alpha1.IncidentSpec{NodeUID: "node-uid", Incidents: []v1alpha1.IncidentEntry{
				{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue}}},
			Status: v1alpha1.IncidentStatus{Conditions: conditions,
				Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}},
		}

		Expect(CachedIncident(incident)).To(Equal(&v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "uid-a", ResourceVersion: "7", Generation: 3,
				DeletionTimestamp: &deleted, Annotations: map[string]string{tracing.Annotation: traceparent}},
			Status: v1alpha1.IncidentStatus{Conditions: conditions},
		}))
	})

	It("keeps only the finalizer of the controller", func() {
		Expect(OwnFinalizer([]string{"a", "b"}, "b")).To(Equal([]string{"b"}))
		Expect(OwnFinalizer([]string{"a"}, "b")).To(BeNil())
		Expect(OwnFinalizer(nil, "b")).To(BeNil())
	})

	It("refuses an object that is not an Incident", func() {
		_, err := TransformIncident(CachedIncident)(&metav1.PartialObjectMetadata{})
		Expect(err).To(MatchError(ContainSubstring("expected an Incident")))
	})
})

// denyStatusUpdates makes the API server deny each write of the status of the Incident name, with a
// ValidatingAdmissionPolicy. It returns a function that lifts the denial. Both wait until the API server applies the
// change of the policy.
func denyStatusUpdates(ctx context.Context, name string) (allow func(context.Context)) {
	GinkgoHelper()

	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "deny-" + name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: new(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
					ResourceNames: []string{name},
					RuleWithOperations: admissionregistrationv1.RuleWithOperations{
						Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
						Rule: admissionregistrationv1.Rule{
							APIGroups:   []string{v1alpha1.GroupVersion.Group},
							APIVersions: []string{"*"},
							Resources:   []string{"incidents/status"},
						},
					},
				}},
			},
			Validations: []admissionregistrationv1.Validation{{Expression: "false", Message: "denied by the spec",
				Reason: new(metav1.StatusReasonForbidden)}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "deny-" + name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: policy.Name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}

	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	Expect(env.Client.Create(ctx, binding)).To(Succeed())

	probe := func(ctx context.Context) error {
		incident := getIncident(ctx, name)
		incident.Status.Conditions = append(incident.Status.Conditions, metav1.Condition{Type: "Probe",
			Status: metav1.ConditionTrue, Reason: "Probe", LastTransitionTime: metav1.Now()})

		return env.Client.Status().Update(ctx, incident, client.DryRunAll)
	}
	Eventually(probe).WithContext(ctx).WithTimeout(10 * time.Second).Should(Satisfy(apierrors.IsForbidden))

	allowed := false
	allow = func(ctx context.Context) {
		if allowed {
			return
		}

		allowed = true

		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
		Eventually(probe).WithContext(ctx).WithTimeout(10 * time.Second).Should(Succeed())
	}
	DeferCleanup(allow)

	return allow
}
