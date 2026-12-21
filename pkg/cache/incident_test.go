package cache

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// traceparent is a W3C trace context of a sampled span.
const traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"

// fullIncident returns an Incident with each field that the cache keeps, and fields that it drops.
func fullIncident() *v1alpha1.Incident {
	at := metav1.NewTime(time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC))

	return &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "uid-a", ResourceVersion: "7", Generation: 3,
			CreationTimestamp: at, DeletionTimestamp: &at,
			Finalizers:      []string{"example.com/hold", v1alpha1.NodeConditionsFinalizer},
			Labels:          map[string]string{"a": "b"},
			Annotations:     map[string]string{"c": "d", tracing.Annotation: traceparent},
			OwnerReferences: []metav1.OwnerReference{{Kind: "Node", Name: "node-a"}},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "quarantine"}}},
		Spec: v1alpha1.IncidentSpec{ResponsePaused: true,
			NodeMeta: &v1alpha1.NodeMeta{Name: "node-a", UID: "node-uid"},
			Incidents: []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeNodeFailed,
				Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"},
				Impact: []v1alpha1.Impact{{Reason: "system:serviceaccount:monitors:gpu-monitor/GpuXidError",
					AutoResolveOnValidation: true}}}}},
		Status: v1alpha1.IncidentStatus{
			Conditions: []metav1.Condition{
				{Type: v1alpha1.ConditionQuarantined, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonSucceeded},
				{Type: v1alpha1.ConditionDrained, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonInProgress},
			},
			Quarantine:  &v1alpha1.QuarantineStatus{ObservedGeneration: 1},
			Drain:       &v1alpha1.DrainStatus{ObservedGeneration: 2},
			Remediation: &v1alpha1.RemediationStatus{ObservedGeneration: 3},
		},
	}
}

var _ = Describe("The Incident transform", func() {
	DescribeTable("keeps the fields that the controllers read",
		func(field func(*v1alpha1.Incident) any) {
			incident := fullIncident()

			cached, err := incidentTransform(incident.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(field(cached.(*v1alpha1.Incident))).To(Equal(field(incident)))
		},
		Entry("the identity, needed by quarantine, drainer, remediation, TTL, node conditions and incident",
			func(i *v1alpha1.Incident) any { return []any{i.Name, i.UID, i.ResourceVersion} }),
		Entry("the generation, needed by quarantine, drainer, remediation, TTL and incident",
			func(i *v1alpha1.Incident) any { return i.Generation }),
		Entry("the creation time, needed by drainer, TTL and the stage metrics",
			func(i *v1alpha1.Incident) any { return i.CreationTimestamp }),
		Entry("the deletion time, needed by quarantine, drainer, remediation, TTL, node conditions and incident",
			func(i *v1alpha1.Incident) any { return i.DeletionTimestamp }),
		Entry("the trace context, needed by quarantine, drainer, remediation, TTL, node conditions and incident",
			func(i *v1alpha1.Incident) any { return i.Annotations[tracing.Annotation] }),
		Entry("the pause of the response, needed by quarantine, drainer, remediation and incident",
			func(i *v1alpha1.Incident) any { return i.Spec.ResponsePaused }),
		Entry("the failures, needed by quarantine, drainer, remediation, TTL, node conditions and incident",
			func(i *v1alpha1.Incident) any { return i.Spec.Incidents }),
		Entry("the Node, needed by quarantine, drainer, remediation, TTL and node conditions",
			func(i *v1alpha1.Incident) any { return i.Spec.NodeMeta }),
		Entry("the conditions, needed by quarantine, drainer, remediation, TTL and incident",
			func(i *v1alpha1.Incident) any { return i.Status.Conditions }),
		Entry("the quarantine section, needed by quarantine", func(i *v1alpha1.Incident) any {
			return i.Status.Quarantine
		}),
		Entry("the drain section, needed by drainer", func(i *v1alpha1.Incident) any { return i.Status.Drain }),
		Entry("the remediation section, needed by remediation",
			func(i *v1alpha1.Incident) any { return i.Status.Remediation }),
	)

	It("keeps only the finalizer of the node condition controller, which needs it", func() {
		cached, err := incidentTransform(fullIncident())
		Expect(err).NotTo(HaveOccurred())
		Expect(cached.(*v1alpha1.Incident).Finalizers).To(Equal([]string{v1alpha1.NodeConditionsFinalizer}))

		Expect(ownFinalizer([]string{"a"}, "b")).To(BeNil())
		Expect(ownFinalizer(nil, "b")).To(BeNil())
	})

	It("drops the labels, the other annotations, the owner references and the managed fields", func() {
		cached, err := incidentTransform(fullIncident())
		Expect(err).NotTo(HaveOccurred())

		incident := cached.(*v1alpha1.Incident)
		Expect(incident.Labels).To(BeNil())
		Expect(incident.Annotations).To(Equal(map[string]string{tracing.Annotation: traceparent}))
		Expect(incident.OwnerReferences).To(BeNil())
		Expect(incident.ManagedFields).To(BeNil())
	})

	It("refuses an object that is not an Incident", func() {
		_, err := incidentTransform(&metav1.PartialObjectMetadata{})
		Expect(err).To(MatchError(ContainSubstring("expected an Incident")))
	})
})

var _ = Describe("The cache, with its field index of the Incidents", func() {
	It("indexes the Incidents by the Node of their nodeMeta, with the fields that the transform keeps",
		func(ctx SpecContext) {
			nodeName := uniqueName("node")
			incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName},
				Spec: fullIncident().Spec}
			incident.Spec.NodeMeta = &v1alpha1.NodeMeta{Name: nodeName, UID: "node-uid"}
			incident.Spec.Incidents[0].Selector.Match = nodeName
			unindexed := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("node")}}

			for _, obj := range []*v1alpha1.Incident{incident, unindexed} {
				Expect(env.Client.Create(ctx, obj)).To(Succeed())
				DeferCleanup(func(ctx context.Context) {
					Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
				})
			}

			options := OptionsFor(nodecache.NewPruningKeys(), nil)
			options.Scheme = env.Scheme

			incidentCache, err := ctrlcache.New(env.Config, options)
			Expect(err).NotTo(HaveOccurred())
			Expect(Setup(ctx, incidentCache, nil)).To(Succeed())

			cacheCtx, cancel := context.WithCancel(context.Background())
			DeferCleanup(cancel)

			go func() {
				defer GinkgoRecover()
				Expect(incidentCache.Start(cacheCtx)).To(Succeed())
			}()

			Expect(incidentCache.WaitForCacheSync(ctx)).To(BeTrue())

			Eventually(func(g Gomega) {
				g.Expect(incidentCache.Get(ctx, client.ObjectKeyFromObject(unindexed), &v1alpha1.Incident{})).
					To(Succeed())

				indexed := &v1alpha1.IncidentList{}
				g.Expect(incidentCache.List(ctx, indexed, client.MatchingFields{IncidentNodeField: nodeName})).
					To(Succeed())
				g.Expect(indexed.Items).To(HaveLen(1))
				g.Expect(indexed.Items[0].Name).To(Equal(nodeName))
				g.Expect(indexed.Items[0].Spec).To(Equal(incident.Spec))
			}).WithContext(ctx).Should(Succeed())

			none := &v1alpha1.IncidentList{}
			Expect(incidentCache.List(ctx, none, client.MatchingFields{IncidentNodeField: unindexed.Name})).
				To(Succeed())
			Expect(none.Items).To(BeEmpty(), "an Incident with no nodeMeta is in no entry of the index")
		})
})
