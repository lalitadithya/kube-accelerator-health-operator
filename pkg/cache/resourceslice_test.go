package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

var _ = Describe("The ResourceSlice transform, which the NewNode rules and the readiness criteria read", func() {
	It("keeps whole a slice of a driver that the expressions name, and of another driver its identity, driver and node",
		func() {
			cached, err := resourceSliceTransform([]string{"gpu.nvidia.com"})(driverSlice("gpu.nvidia.com"))
			Expect(err).NotTo(HaveOccurred())
			Expect(cached).To(Equal(wholeSlice("gpu.nvidia.com")), "a slice of a named driver")

			cached, err = resourceSliceTransform([]string{"gpu.nvidia.com"})(driverSlice("dra.net"))
			Expect(err).NotTo(HaveOccurred())
			Expect(cached).To(
				Equal(&resourcev1.ResourceSlice{
					TypeMeta: metav1.TypeMeta{Kind: "ResourceSlice", APIVersion: "resource.k8s.io/v1"},
					ObjectMeta: metav1.ObjectMeta{
						Name:            "node-a-dra.net",
						UID:             types.UID("slice-uid"),
						ResourceVersion: "7",
					},
					Spec: resourcev1.ResourceSliceSpec{Driver: "dra.net", NodeName: &sliceNode},
				}),
				"a slice of another driver",
			)

			cached, err = resourceSliceTransform(nil)(driverSlice("dra.net"))
			Expect(err).NotTo(HaveOccurred())
			Expect(cached).To(Equal(wholeSlice("dra.net")), "a slice when the expressions name no driver")
		})

	It("keeps whole a slice of each driver for a NewNode rule that can read the devices of another driver", func() {
		watch := ResourceSliceWatch(
			[]lifecyclepolicy.Rule{{
				Name: "gpu-nodes/new-nodes",
				LifecycleRule: &incidentv1alpha1.LifecycleRule{
					Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{
							Kind: incidentv1alpha1.RuleKindNode,
							Expression: "resourceSlices.exists(s, s.spec.driver == 'gpu.nvidia.com' || " +
								"size(s.spec.devices) > 0)",
						}},
					},
				},
			}},
			&readiness.Criteria{},
		)

		cached, err := resourceSliceTransform(watch.Drivers)(driverSlice("dra.net"))
		Expect(err).NotTo(HaveOccurred())
		Expect(cached).To(Equal(wholeSlice("dra.net")))
	})
})

// sliceNode is the node of the ResourceSlices of the specs.
var sliceNode = "node-a"

// driverSlice returns a ResourceSlice of the driver on sliceNode, with one device and managed fields.
func driverSlice(driver string) *resourcev1.ResourceSlice {
	return &resourcev1.ResourceSlice{
		TypeMeta: metav1.TypeMeta{Kind: "ResourceSlice", APIVersion: "resource.k8s.io/v1"},
		ObjectMeta: metav1.ObjectMeta{
			Name:            "node-a-" + driver,
			UID:             types.UID("slice-uid"),
			ResourceVersion: "7",
			Labels:          map[string]string{"app": "driver"},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Spec: resourcev1.ResourceSliceSpec{
			Driver:   driver,
			NodeName: &sliceNode,
			Pool:     resourcev1.ResourcePool{Name: sliceNode, ResourceSliceCount: 1},
			Devices:  []resourcev1.Device{{Name: "device-0"}},
		},
	}
}

// wholeSlice returns the slice of the driver as the cache keeps it whole: with no managed fields.
func wholeSlice(driver string) *resourcev1.ResourceSlice {
	whole := driverSlice(driver)
	whole.ManagedFields = nil

	return whole
}
