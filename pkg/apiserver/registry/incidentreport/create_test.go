package incidentreport

import (
	"context"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
)

// requestContext returns the context of a request of the server for a cluster-scoped resource: the namespace of the
// request is empty.
func requestContext() context.Context {
	return genericapirequest.WithNamespace(genericapirequest.NewContext(), metav1.NamespaceNone)
}

// newReport returns a report of a failure of the node, as a writer sends it: a spec, and no metadata.
func newReport(node string) *apiserver.IncidentReport {
	return &apiserver.IncidentReport{Spec: nodeFailure("", node, 0).Spec}
}

// hashOf returns the hash of the spec of report, in the version v1alpha1.
func hashOf(report *apiserver.IncidentReport) string {
	GinkgoHelper()

	spec := &v1alpha1.IncidentReportSpec{}
	Expect(v1alpha1.Convert_apiserver_IncidentReportSpec_To_v1alpha1_IncidentReportSpec(&report.Spec, spec,
		nil)).To(Succeed())

	hash, err := v1alpha1.Hash(spec)
	Expect(err).NotTo(HaveOccurred())

	return hash
}

// create creates report in storage with the options, and returns the report that the storage returns.
func create(storage *REST, report *apiserver.IncidentReport, opts *metav1.CreateOptions) (*apiserver.IncidentReport,
	error) {
	created, err := storage.Create(requestContext(), report, rest.ValidateAllObjectFunc, opts)
	if err != nil {
		return nil, err
	}

	return created.(*apiserver.IncidentReport), nil
}

// expectNoReport checks that storage has no report, and that its store has written nothing.
func expectNoReport(storage *REST) {
	GinkgoHelper()

	list, err := storage.List(requestContext(), nil)
	Expect(err).NotTo(HaveOccurred())
	Expect(list).To(HaveField("Items", BeEmpty()))
	Expect(list).To(HaveField("ResourceVersion", "1"))
}

// collision returns two new reports with different specs and the same name. A name has 7 hexadecimal characters, so
// about 20,000 specs give two specs with the same name. The search reads the same specs each time, so it finds the
// same two reports, in less than a second.
func collision() (first, second *apiserver.IncidentReport) {
	GinkgoHelper()

	names := map[string]*apiserver.IncidentReport{}

	for i := range 1_000_000 {
		report := newReport("node-1")
		report.Spec.Measurements = map[string]runtime.RawExtension{"sequence": {
			Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"%d"}`, i)}}

		name := hashOf(report)[:v1alpha1.NameLength]
		if other, ok := names[name]; ok {
			return other, report
		}

		names[name] = report
	}

	Fail("no two specs have the same name")

	return nil, nil
}

var _ = Describe("A create of an IncidentReport", func() {
	It("names the report with the first 7 characters of the hash of its spec, and sets its metadata", func() {
		storage := newStorage()

		created, err := create(storage, newReport("node-1"), &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		hash := hashOf(created)
		Expect(created.Name).To(HaveLen(7))
		Expect(created.Name).To(Equal(hash[:v1alpha1.NameLength]))
		Expect(created.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, hash))
		Expect(created.UID).NotTo(BeEmpty())
		Expect(created.CreationTimestamp.Time).To(Equal(now))
		Expect(created.ResourceVersion).To(Equal("2"))

		got, err := storage.Get(requestContext(), created.Name, &metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(created))
	})

	It("accepts a report with the name of its hash", func() {
		report := newReport("node-1")
		report.Name = hashOf(report)[:v1alpha1.NameLength]

		created, err := create(newStorage(), report, &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(created.Name).To(Equal(report.Name))
	})

	It("refuses a report with another name, tells the name of the hash, and writes nothing", func() {
		storage := newStorage()
		report := newReport("node-1")
		report.Name = "report-1"
		want := hashOf(report)[:v1alpha1.NameLength]

		_, err := create(storage, report, &metav1.CreateOptions{})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring(`metadata.name: Invalid value: "report-1": must be ` + want)))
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
			HaveField("Group", apiserver.GroupName),
			HaveField("Kind", "IncidentReport"),
			HaveField("Causes", ConsistOf(HaveField("Field", "spec.agent"), HaveField("Field", "spec.status")))))
		expectNoReport(storage)
	})

	It("writes nothing for a heartbeat with another startTime: the reply is AlreadyExists", func() {
		storage := newStorage()
		first := newReport("node-1")
		first.Spec.StartTime = &metav1.Time{Time: now.Add(-time.Hour)}

		created, err := create(storage, first, &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		heartbeat := newReport("node-1")
		heartbeat.Spec.StartTime = &metav1.Time{Time: now}

		_, err = create(storage, heartbeat, &metav1.CreateOptions{})
		Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)

		list, err := storage.List(requestContext(), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(HaveField("ResourceVersion", "2"), "the revision moved")
		Expect(list).To(HaveField("Items", ConsistOf(And(
			HaveField("UID", created.UID),
			HaveField("Spec.StartTime", first.Spec.StartTime)))))
	})

	It("refuses a report whose name collides with the name of a stored report: the reply is Conflict", func() {
		first, second := collision()
		Expect(second.Spec).NotTo(Equal(first.Spec))

		storage := newStorage()
		created, err := create(storage, first, &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		_, err = create(storage, second, &metav1.CreateOptions{})
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(And(ContainSubstring(created.Name), ContainSubstring(hashOf(first)),
			ContainSubstring(hashOf(second)))))

		list, err := storage.List(requestContext(), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(list).To(HaveField("ResourceVersion", "2"), "the revision moved")
		Expect(list).To(HaveField("Items", ConsistOf(HaveField("Spec", first.Spec))))
	})

	It("writes nothing for a dry run, and returns the report with its name", func() {
		storage := newStorage()

		created, err := create(storage, newReport("node-1"), &metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		Expect(err).NotTo(HaveOccurred())
		Expect(created.Name).To(HaveLen(7))
		Expect(created.ResourceVersion).To(BeEmpty())
		expectNoReport(storage)
	})

	// The apiserver has no admission. A later version can turn it on: its validation runs after the checks of the
	// storage, as in the generic registry of k8s.io/apiserver.
	It("returns the error of the admission, and writes nothing", func() {
		storage := newStorage()
		denied := apierrors.NewForbidden(apiserver.IncidentReportsResource, "", errors.New("denied by a policy"))

		_, err := storage.Create(requestContext(), newReport("node-1"), func(context.Context, runtime.Object) error {
			return denied
		}, &metav1.CreateOptions{})
		Expect(err).To(MatchError(denied))
		expectNoReport(storage)
	})

	It("refuses an object that is not a report", func() {
		_, err := newStorage().Create(requestContext(), &apiserver.IncidentReportList{}, rest.ValidateAllObjectFunc,
			&metav1.CreateOptions{})
		Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
	})
})
