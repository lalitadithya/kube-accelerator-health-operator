package incidentreport

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
)

var _ = Describe("The storage of the IncidentReports", func() {
	It("tells discovery the kind, the scope and the names of the resource", func() {
		storage := newStorage()

		Expect(storage.New()).To(BeAssignableToTypeOf(&v1alpha1.IncidentReport{}))
		Expect(storage.NewList()).To(BeAssignableToTypeOf(&v1alpha1.IncidentReportList{}))
		Expect(storage.NamespaceScoped()).To(BeFalse())
		Expect(storage.Kind()).To(Equal("IncidentReport"))
		Expect(storage.GetSingularName()).To(Equal("incidentreport"))
		Expect(storage.ShortNames()).To(Equal([]string{"ir"}))
	})

	// metrics-server: pkg/api/node_test.go: TestNodeGet/Normal
	It("gets a report of the store", func() {
		storage := newStorage(nodeFailure("report1", "node-1", time.Minute))

		got, err := storage.Get(genericapirequest.NewContext(), "report1", &metav1.GetOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(HaveField("Name", "report1"))
		Expect(got).To(HaveField("ResourceVersion", "2"))
	})

	// metrics-server: pkg/api/node_test.go: TestNodeGet/Node doesn't exist
	It("returns NotFound and no object for a name that the store does not have", func() {
		got, err := newStorage().Get(genericapirequest.NewContext(), "report1", &metav1.GetOptions{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
		Expect(got).To(BeNil())
	})

	// metrics-server: pkg/api/node_test.go: TestNodeList/With FieldOptions
	It("lists the reports of the store that the options select", func() {
		storage := newStorage(nodeFailure("report1", "node-1", time.Minute),
			gpuFailure("report2", "node-2", "gpu-1a2b", time.Minute))

		got, err := storage.List(genericapirequest.NewContext(),
			&metainternalversion.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", "report2")})
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeAssignableToTypeOf(&v1alpha1.IncidentReportList{}))
		Expect(got.(*v1alpha1.IncidentReportList).Items).To(ConsistOf(HaveField("Name", "report2")))
		Expect(got.(*v1alpha1.IncidentReportList).ResourceVersion).To(Equal("3"))
	})

	It("returns the error of the store, and no object", func() {
		got, err := newStorage().List(genericapirequest.NewContext(),
			&metainternalversion.ListOptions{ResourceVersion: "abc"})
		Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
		Expect(got).To(BeNil())
	})
})
