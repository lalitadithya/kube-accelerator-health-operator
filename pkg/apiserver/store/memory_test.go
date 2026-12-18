package store

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
)

// report returns a report of a failure of the node node-1, with the name and
// the labels.
func report(name string, reportLabels map[string]string) *apiserver.IncidentReport {
	return &apiserver.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: reportLabels},
		Spec: apiserver.IncidentReportSpec{
			Impact: apiserver.Impact{Scope: apiserver.ScopeNode, ComponentKind: "node", Name: "node-1", Node: "node-1"},
			Agent:  "health-check",
			Reason: "XidError",
			Status: apiserver.IncidentStatusCritical,
		},
	}
}

// The full hashes of the reports of the create specs. They start with the same 7 characters, so the names of their
// reports collide.
var (
	hash1 = "abc1234" + strings.Repeat("1", 57)
	hash2 = "abc1234" + strings.Repeat("2", 57)
)

// hashed returns a report with the name abc1234 and the hash annotation, as the storage sends it to the store.
func hashed(hash string) *apiserver.IncidentReport {
	r := report(hash[:v1alpha1.NameLength], nil)
	r.Annotations = map[string]string{v1alpha1.HashAnnotation: hash}

	return r
}

// dryRun are the options of a create with the dry run.
var dryRun = &metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}

// threeReports returns a store with three reports, added in the order
// report3, report1, report2. Their labels are the labels of the nodes of the
// specs of metrics-server. The revision of the store is 4.
func threeReports() *Memory {
	return NewMemory(
		report("report3", map[string]string{"labelKey": "otherValue"}),
		report("report1", map[string]string{"labelKey": "labelValue"}),
		report("report2", map[string]string{"otherKey": "labelValue"}),
	)
}

// names returns the names of the reports of list, in order.
func names(list *apiserver.IncidentReportList) []string {
	var result []string
	for i := range list.Items {
		result = append(result, list.Items[i].Name)
	}

	return result
}

// list lists the reports of m with opts, and fails the spec on an error.
func list(ctx context.Context, m *Memory, opts *metainternalversion.ListOptions) *apiserver.IncidentReportList {
	GinkgoHelper()

	result, err := m.List(ctx, opts)
	Expect(err).NotTo(HaveOccurred())

	return result
}

var _ = Describe("Memory", func() {
	It("gives each report the revision of its write as its resourceVersion, after the revision 1 of the empty store",
		func(ctx SpecContext) {
			m := threeReports()

			for name, revision := range map[string]string{"report3": "2", "report1": "3", "report2": "4"} {
				got, err := m.Get(ctx, name, &metav1.GetOptions{})
				Expect(err).NotTo(HaveOccurred())
				Expect(got.ResourceVersion).To(Equal(revision), name)
			}

			Expect(list(ctx, m, nil).ResourceVersion).To(Equal("4"))
			Expect(list(ctx, NewMemory(), nil).ResourceVersion).To(Equal("1"))
		})

	It("keeps copies: a change of a report or of a result does not change the store", func(ctx SpecContext) {
		added := report("report1", nil)
		m := NewMemory(added)
		added.Spec.Reason = "changed"

		got, err := m.Get(ctx, "report1", &metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.Spec.Reason).To(Equal("XidError"))

		got.Spec.Reason = "changed"
		list(ctx, m, nil).Items[0].Spec.Agent = "changed"

		got, err = m.Get(ctx, "report1", &metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.Spec.Reason).To(Equal("XidError"))
		Expect(got.Spec.Agent).To(Equal("health-check"))
	})

	Describe("Create", func() {
		It("adds a report with the next revision as its resourceVersion, and keeps a copy", func(ctx SpecContext) {
			m := NewMemory()
			added := hashed(hash1)

			created, err := m.Create(ctx, added, &metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(created.Name).To(Equal("abc1234"))
			Expect(created.ResourceVersion).To(Equal("2"))
			Expect(list(ctx, m, nil).ResourceVersion).To(Equal("2"))

			added.Spec.Reason = "changed"
			created.Spec.Agent = "changed"

			got, err := m.Get(ctx, "abc1234", &metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(got.ResourceVersion).To(Equal("2"))
			Expect(got.Spec.Reason).To(Equal("XidError"))
			Expect(got.Spec.Agent).To(Equal("health-check"))
		})

		It("writes nothing for a heartbeat: a report with the same name and the same hash is AlreadyExists",
			func(ctx SpecContext) {
				m := NewMemory()
				first := hashed(hash1)
				first.UID = "first"
				_, err := m.Create(ctx, first, nil)
				Expect(err).NotTo(HaveOccurred())

				heartbeat := hashed(hash1)
				heartbeat.UID = "heartbeat"
				_, err = m.Create(ctx, heartbeat, nil)
				Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)
				Expect(err).To(MatchError(
					`incidentreports.apiserver.accelerator-health.node.x-k8s.io "abc1234" already exists`))

				got, err := m.Get(ctx, "abc1234", &metav1.GetOptions{})
				Expect(err).NotTo(HaveOccurred())
				Expect(got.UID).To(BeEquivalentTo("first"))
				Expect(list(ctx, m, nil).ResourceVersion).To(Equal("2"), "the revision moved")
			})

		It("refuses a report whose name collides: another hash is a Conflict, and the store keeps its report",
			func(ctx SpecContext) {
				m := NewMemory(hashed(hash1))

				_, err := m.Create(ctx, hashed(hash2), nil)
				Expect(apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
				Expect(err).To(MatchError(And(ContainSubstring(`"abc1234"`), ContainSubstring(hash1),
					ContainSubstring(hash2))))

				got, err := m.Get(ctx, "abc1234", &metav1.GetOptions{})
				Expect(err).NotTo(HaveOccurred())
				Expect(got.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, hash1))
				Expect(list(ctx, m, nil).ResourceVersion).To(Equal("2"), "the revision moved")
			})

		// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/dryrun.go: DryRunnableStorage.Create
		It("writes nothing for a dry run, and returns the report with no resourceVersion", func(ctx SpecContext) {
			m := NewMemory()

			created, err := m.Create(ctx, hashed(hash1), dryRun)
			Expect(err).NotTo(HaveOccurred())
			Expect(created.Name).To(Equal("abc1234"))
			Expect(created.ResourceVersion).To(BeEmpty())

			_, err = m.Get(ctx, "abc1234", &metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
			Expect(list(ctx, m, nil).ResourceVersion).To(Equal("1"))
		})

		It("returns AlreadyExists and Conflict for a dry run too", func(ctx SpecContext) {
			m := NewMemory(hashed(hash1))

			_, err := m.Create(ctx, hashed(hash1), dryRun)
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)

			_, err = m.Create(ctx, hashed(hash2), dryRun)
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
		})
	})

	Describe("Get", func() {
		// metrics-server: pkg/api/node_test.go: TestNodeGet/Normal
		It("returns the report with the name", func(ctx SpecContext) {
			got, err := threeReports().Get(ctx, "report1", &metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(got.Name).To(Equal("report1"))
			Expect(got.Labels).To(Equal(map[string]string{"labelKey": "labelValue"}))
			Expect(got.Spec.Reason).To(Equal("XidError"))
		})

		// metrics-server: pkg/api/node_test.go: TestNodeGet/Empty response
		It("returns NotFound of the resource incidentreports for a name that it does not have", func(ctx SpecContext) {
			_, err := threeReports().Get(ctx, "report4", &metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)

			var status apierrors.APIStatus
			Expect(errors.As(err, &status)).To(BeTrue())
			Expect(status.Status().Details).To(And(
				HaveField("Group", apiserver.GroupName),
				HaveField("Kind", "incidentreports"),
				HaveField("Name", "report4")))
		})

		// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/store_tests.go: RunTestGet/too high resource version
		It("returns a timeout with the cause ResourceVersionTooLarge for a resourceVersion newer than the store",
			func(ctx SpecContext) {
				_, err := threeReports().Get(ctx, "report1",
					&metav1.GetOptions{ResourceVersion: strconv.FormatInt(math.MaxInt64, 10)})
				Expect(storage.IsTooLargeResourceVersion(err)).To(BeTrue(), "%v", err)
			})

		It("returns the report for the resourceVersion 0, an earlier one or the current one", func(ctx SpecContext) {
			m := threeReports()

			for _, resourceVersion := range []string{"0", "2", "4"} {
				got, err := m.Get(ctx, "report1", &metav1.GetOptions{ResourceVersion: resourceVersion})
				Expect(err).NotTo(HaveOccurred(), resourceVersion)
				Expect(got.Name).To(Equal("report1"))
			}
		})
	})

	Describe("List", func() {
		// metrics-server: pkg/api/node_test.go: TestNodeList/No error
		It("returns all the reports, sorted by name, with the revision of the store as the resourceVersion",
			func(ctx SpecContext) {
				got := list(ctx, threeReports(), &metainternalversion.ListOptions{})
				Expect(names(got)).To(Equal([]string{"report1", "report2", "report3"}))
				Expect(got.ResourceVersion).To(Equal("4"))
				Expect(got.Continue).To(BeEmpty())
			})

		It("returns an empty list, not a nil list, from an empty store", func(ctx SpecContext) {
			got := list(ctx, NewMemory(), &metainternalversion.ListOptions{})
			Expect(got.Items).NotTo(BeNil())
			Expect(got.Items).To(BeEmpty())
		})

		It("ignores the limit, and returns all the reports with no continue token", func(ctx SpecContext) {
			got := list(ctx, threeReports(), &metainternalversion.ListOptions{Limit: 1})
			Expect(names(got)).To(HaveLen(3))
			Expect(got.Continue).To(BeEmpty())
		})

		DescribeTable("returns the reports that the selectors select",
			func(ctx SpecContext, opts *metainternalversion.ListOptions, want []string) {
				Expect(names(list(ctx, threeReports(), opts))).To(Equal(want))
			},
			// metrics-server: pkg/api/node_test.go: TestNodeList/Empty response
			Entry("a field selector of a name that the store does not have",
				&metainternalversion.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", "report4")},
				nil),
			// metrics-server: pkg/api/node_test.go: TestNodeList/With FieldOptions
			Entry("a field selector of a name",
				&metainternalversion.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", "report2")},
				[]string{"report2"}),
			Entry("a field selector that excludes a name",
				&metainternalversion.ListOptions{FieldSelector: fields.OneTermNotEqualSelector("metadata.name", "report2")},
				[]string{"report1", "report3"}),
			// metrics-server: pkg/api/node_test.go: TestNodeList/With Label selectors
			Entry("a label selector",
				&metainternalversion.ListOptions{LabelSelector: labels.SelectorFromSet(labels.Set{"labelKey": "labelValue"})},
				[]string{"report1"}),
			// metrics-server: pkg/api/node_test.go: TestNodeList/With both fields and label selectors
			Entry("a field selector and a label selector",
				&metainternalversion.ListOptions{
					FieldSelector: fields.OneTermEqualSelector("metadata.name", "report3"),
					LabelSelector: labels.SelectorFromSet(labels.Set{"labelKey": "otherValue"}),
				},
				[]string{"report3"}),
			Entry("a field selector and a label selector that select different reports",
				&metainternalversion.ListOptions{
					FieldSelector: fields.OneTermEqualSelector("metadata.name", "report1"),
					LabelSelector: labels.SelectorFromSet(labels.Set{"labelKey": "otherValue"}),
				},
				nil),
			Entry("a field selector of metadata.namespace, which a cluster-scoped report does not have",
				&metainternalversion.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.namespace", "default")},
				nil),
		)

		// The store keeps no history. It serves a list at its current revision, or at a resourceVersion that allows
		// it.
		DescribeTable("serves the current revision when the resourceVersion of the list allows it",
			func(ctx SpecContext, resourceVersion string, match metav1.ResourceVersionMatch, limit int64) {
				got := list(ctx, threeReports(), &metainternalversion.ListOptions{ResourceVersion: resourceVersion,
					ResourceVersionMatch: match, Limit: limit})
				Expect(names(got)).To(HaveLen(3))
				Expect(got.ResourceVersion).To(Equal("4"))
			},
			Entry("no resourceVersion", "", metav1.ResourceVersionMatch(""), int64(0)),
			// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/store_tests.go: RunTestGetListNonRecursive
			Entry("the resourceVersion 0", "0", metav1.ResourceVersionMatch(""), int64(0)),
			Entry("the resourceVersion 0 and the match NotOlderThan", "0", metav1.ResourceVersionMatchNotOlderThan,
				int64(0)),
			Entry("the current revision and the match Exact", "4", metav1.ResourceVersionMatchExact, int64(0)),
			Entry("an earlier revision and the match NotOlderThan", "2", metav1.ResourceVersionMatchNotOlderThan,
				int64(0)),
			Entry("an earlier revision, with no match and no limit", "2", metav1.ResourceVersionMatch(""), int64(0)),
			Entry("the current revision with a limit and no match", "4", metav1.ResourceVersionMatch(""), int64(1)),
		)

		DescribeTable("rejects a resourceVersion that the store cannot serve",
			func(ctx SpecContext, resourceVersion string, match metav1.ResourceVersionMatch, limit int64,
				matchError func(error) bool) {
				_, err := threeReports().List(ctx, &metainternalversion.ListOptions{ResourceVersion: resourceVersion,
					ResourceVersionMatch: match, Limit: limit})
				Expect(err).To(HaveOccurred())
				Expect(matchError(err)).To(BeTrue(), "%v", err)
			},
			// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/store_tests.go: RunTestList/rejects invalid resource version
			Entry("a resourceVersion that is not a number: BadRequest", "abc", metav1.ResourceVersionMatch(""),
				int64(0), apierrors.IsBadRequest),
			// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/store_tests.go: RunTestList/rejects resource version set too high
			Entry("a resourceVersion newer than the store: ResourceVersionTooLarge",
				strconv.FormatInt(math.MaxInt64, 10), metav1.ResourceVersionMatch(""), int64(0),
				storage.IsTooLargeResourceVersion),
			// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/store_tests.go: RunTestList/test List with future resource version, match=Exact
			Entry("a newer resourceVersion and the match Exact: ResourceVersionTooLarge", "5",
				metav1.ResourceVersionMatchExact, int64(0), storage.IsTooLargeResourceVersion),
			// The store keeps no earlier revision, so it cannot serve the list as it was.
			Entry("an earlier revision and the match Exact: Expired", "2", metav1.ResourceVersionMatchExact,
				int64(0), apierrors.IsResourceExpired),
			Entry("an earlier revision with a limit and no match, which is Exact too: Expired", "2",
				metav1.ResourceVersionMatch(""), int64(1), apierrors.IsResourceExpired),
		)
	})
})
