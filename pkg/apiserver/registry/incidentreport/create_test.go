package incidentreport

import (
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// requestContext returns the context of a request for a cluster-scoped resource: its namespace is empty.
func requestContext() context.Context {
	return genericapirequest.WithNamespace(genericapirequest.NewContext(), metav1.NamespaceNone)
}

// newReport returns a report of a failure of the node, as a writer sends it: a spec, and no metadata.
func newReport(node string) *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{Spec: nodeFailure("", node, 0).Spec}
}

// uuidName matches the name that the apiserver gives to a report: a UUID in lowercase.
const uuidName = `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`

// storedName is a UUID name that a request of a spec sets.
const storedName = "3f6c2a9e-8b1d-4e7f-a052-9c4d1e6b7a38"

// create creates report in storage with the options, and returns the report that the storage returns.
func create(storage *REST, report *v1alpha1.IncidentReport, opts *metav1.CreateOptions) (*v1alpha1.IncidentReport,
	error) {
	created, err := storage.Create(requestContext(), report, rest.ValidateAllObjectFunc, opts)
	if err != nil {
		return nil, err
	}

	return created.(*v1alpha1.IncidentReport), nil
}

// expectNoReport checks that storage has no report, and that its store has written nothing.
func expectNoReport(storage *REST) {
	GinkgoHelper()

	list, err := storage.List(requestContext(), nil)
	Expect(err).NotTo(HaveOccurred())
	Expect(list).To(HaveField("Items", BeEmpty()))
	Expect(list).To(HaveField("ResourceVersion", "1"))
}

var _ = Describe("A create of an IncidentReport", func() {
	It("names a report that has no name with a UUID, and sets its metadata", func() {
		storage := newStorage()

		created, err := create(storage, newReport("node-1"), &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		Expect(created.Name).To(MatchRegexp(uuidName))
		Expect(created.Annotations).To(BeEmpty())
		Expect(created.UID).NotTo(BeEmpty())
		Expect(created.CreationTimestamp.Time).To(BeTemporally("==", now))
		Expect(created.ResourceVersion).To(Equal("2"))

		got, err := storage.Get(requestContext(), created.Name, &metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(created))
	})

	It("accepts a report with a UUID name", func() {
		report := newReport("node-1")
		report.Name = storedName

		created, err := create(newStorage(), report, &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(created.Name).To(Equal(storedName))
	})

	It("refuses a report with a name that is not a UUID, and writes nothing", func() {
		storage := newStorage()
		report := newReport("node-1")
		report.Name = "report-1"

		_, err := create(storage, report, &metav1.CreateOptions{})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring(`metadata.name: Invalid value: "report-1": must be a UUID`)))
		expectNoReport(storage)
	})

	It("refuses a generateName, because the apiserver sets the name", func() {
		storage := newStorage()
		report := newReport("node-1")
		report.GenerateName = "report-"

		_, err := create(storage, report, &metav1.CreateOptions{})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("metadata.generateName: Forbidden")))
		expectNoReport(storage)
	})

	It("refuses a report that the checks refuse, with each error of a field, and writes nothing", func() {
		storage := newStorage()
		report := newReport("node-1")
		report.Spec.Agent = ""
		report.Spec.Status = "Critical"

		_, err := create(storage, report, &metav1.CreateOptions{})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)

		var status apierrors.APIStatus
		Expect(errors.As(err, &status)).To(BeTrue())
		Expect(status.Status().Details).To(And(
			HaveField("Group", v1alpha1.APIGroupName),
			HaveField("Kind", "IncidentReport"),
			HaveField("Causes", ConsistOf(HaveField("Field", "spec.agent"), HaveField("Field", "spec.status")))))
		expectNoReport(storage)
	})

	It("gives a resend of a report a new name: the storage keeps both reports", func() {
		storage := newStorage()

		first, err := create(storage, newReport("node-1"), &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		resend, err := create(storage, newReport("node-1"), &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(resend.Name).NotTo(Equal(first.Name))
		Expect(resend.Spec).To(Equal(first.Spec))

		list, err := storage.List(requestContext(), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(HaveField("Items", ConsistOf(HaveField("UID", first.UID), HaveField("UID", resend.UID))))
	})

	It("refuses a report with the name of a stored report: the reply is AlreadyExists, and it writes nothing",
		func() {
			stored := nodeFailure(storedName, "node-1", time.Hour)
			storage := newStorage(stored)

			report := newReport("node-2")
			report.Name = storedName

			_, err := create(storage, report, &metav1.CreateOptions{})
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)

			list, err := storage.List(requestContext(), nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(list).To(HaveField("ResourceVersion", "2"), "the revision moved")
			Expect(list).To(HaveField("Items", ConsistOf(HaveField("Spec", stored.Spec))))
		})

	It("writes nothing for a dry run, and returns the report with its name", func() {
		storage := newStorage()

		created, err := create(storage, newReport("node-1"), &metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		Expect(err).NotTo(HaveOccurred())
		Expect(created.Name).To(MatchRegexp(uuidName))
		Expect(created.ResourceVersion).To(BeEmpty())
		expectNoReport(storage)
	})

	It("returns the error of the admission, and writes nothing", func() {
		storage := newStorage()
		denied := apierrors.NewForbidden(internalversion.IncidentReportsResource, "", errors.New("denied by a policy"))

		_, err := storage.Create(requestContext(), newReport("node-1"), func(context.Context, runtime.Object) error {
			return denied
		}, &metav1.CreateOptions{})
		Expect(err).To(MatchError(denied))
		expectNoReport(storage)
	})

	It("refuses an object that is not a report", func() {
		_, err := newStorage().Create(requestContext(), &v1alpha1.IncidentReportList{}, rest.ValidateAllObjectFunc,
			&metav1.CreateOptions{})
		Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
	})
})
