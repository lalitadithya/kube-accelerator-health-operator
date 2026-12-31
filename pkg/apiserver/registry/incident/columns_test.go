package incident

import (
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

// incidentCRD is the CustomResourceDefinition of the Incidents in the chart, from the markers of the Go type.
const incidentCRD = "../../../../deploy/kube-accelerator-health-operator/files/crds/" +
	"accelerator-health.node.x-k8s.io_incidents.yaml"

var _ = Describe("The table of the Incidents", func() {
	It("has the printer columns of the CustomResourceDefinition, so that kubectl shows the same in each mode",
		func() {
			content, err := os.ReadFile(incidentCRD)
			Expect(err).NotTo(HaveOccurred())

			crd := &apiextensionsv1.CustomResourceDefinition{}
			Expect(yaml.Unmarshal(content, crd)).To(Succeed())
			Expect(crd.Spec.Versions).To(HaveLen(1))

			Expect(Columns).To(Equal(crd.Spec.Versions[0].AdditionalPrinterColumns))
		})
})
