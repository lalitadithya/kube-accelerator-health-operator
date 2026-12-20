package server

import (
	"math/rand"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/apitesting"
	"k8s.io/apimachinery/pkg/api/apitesting/fuzzer"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metafuzzer "k8s.io/apimachinery/pkg/apis/meta/fuzzer"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// roundTrips is the number of random objects of each kind in the round trip.
const roundTrips = 50

var _ = Describe("The scheme of the apiserver", func() {
	It("has v1alpha1 as the preferred version of the group", func() {
		Expect(Scheme.PrioritizedVersionsForGroup(v1alpha1.APIGroupName)).To(Equal(
			[]schema.GroupVersion{v1alpha1.APIGroupVersion}))
		Expect(Scheme.IsVersionRegistered(v1alpha1.APIGroupVersion)).To(BeTrue())
	})

	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/scheme_test.go: TestRoundTripTypes
	DescribeTable("keeps every field of a random object through v1alpha1 and JSON",
		func(kind string) {
			filler := fuzzer.FuzzerFor(metafuzzer.Funcs, rand.NewSource(GinkgoRandomSeed()), Codecs)
			codec := apitesting.TestCodec(Codecs, v1alpha1.APIGroupVersion)

			for range roundTrips {
				original, err := Scheme.New(internalversion.SchemeGroupVersion.WithKind(kind))
				Expect(err).NotTo(HaveOccurred())

				filler.Fill(original)

				typeMeta, err := apimeta.TypeAccessor(original)
				Expect(err).NotTo(HaveOccurred())
				typeMeta.SetKind("")
				typeMeta.SetAPIVersion("")

				object := original.DeepCopyObject()
				Expect(apiequality.Semantic.DeepEqual(original, object)).To(BeTrue(), "DeepCopy changed the object")

				data, err := runtime.Encode(codec, object)
				Expect(err).NotTo(HaveOccurred())

				again, err := runtime.Encode(codec, object)
				Expect(err).NotTo(HaveOccurred())
				Expect(again).To(Equal(data), "the JSON of the object is not stable")

				decoded, err := runtime.Decode(codec, data)
				Expect(err).NotTo(HaveOccurred())
				Expect(apiequality.Semantic.DeepEqual(original, decoded)).To(BeTrue(),
					"the round trip changed the object:\n%s", string(data))

				fuzzer.ValueFuzz(object)
				Expect(apiequality.Semantic.DeepEqual(original, decoded)).To(BeTrue(),
					"a change of the deep copy changed the original")
			}
		},
		Entry("IncidentReport", "IncidentReport"),
		Entry("IncidentReportList", "IncidentReportList"),
		Entry("Incident", "Incident"),
		Entry("IncidentList", "IncidentList"),
	)
})
