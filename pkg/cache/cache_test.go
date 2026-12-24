package cache

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/randfill"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// The label and annotation keys of the Nodes and of the Pods that the rules of the specs read.
const (
	// quarantineLabel is a label key that a quarantine rule reads.
	quarantineLabel = "example.com/quarantine"
	// quarantineAnnotation is an annotation key that a quarantine rule reads.
	quarantineAnnotation = "example.com/quarantine-note"
	// ownedLabel is a label key that the quarantine controller owns on a Node.
	ownedLabel = "example.com/owned"
	// drainerLabel is a label key that a drainer rule reads.
	drainerLabel = "example.com/drainer"
	// podLabel is the label key of the Pods that the drainer reads.
	podLabel = "app"
)

// pruningKeys returns the Node keys of the label keys, the annotation keys and the Node rule expressions.
func pruningKeys(labels, annotations, expressions []string) *nodecache.Keys {
	keys := nodecache.NewPruningKeys()

	for _, label := range labels {
		keys.AddLabel(label)
	}

	for _, annotation := range annotations {
		keys.AddAnnotation(annotation)
	}

	for _, expression := range expressions {
		keys.AddNodeExpression(expression)
	}

	return &keys
}

// filler fills the objects of the specs with random values.
var filler = randfill.New().
	NilChance(0.2).
	NumElements(1, 3).
	Funcs(
		func(timestamp *metav1.Time, fill randfill.Continue) {
			*timestamp = metav1.Unix(fill.Int63n(1<<32), 0)
		},
		func(timestamp **metav1.Time, fill randfill.Continue) {
			if fill.Bool() {
				*timestamp = new(metav1.Unix(fill.Int63n(1<<32), 0))
			}
		},
		func(extension *runtime.RawExtension, fill randfill.Continue) {
			*extension = runtime.RawExtension{Raw: []byte(`{"key":"` + fill.String(8) + `"}`)}
		},
	)

// randomNode returns a random Node with managed fields of the quarantine and a condition of the incident controller.
func randomNode() *corev1.Node {
	node := &corev1.Node{}
	filler.Fill(node)

	node.ManagedFields = append(
		node.ManagedFields,
		metav1.ManagedFieldsEntry{
			Manager:   "quarantine",
			Operation: metav1.ManagedFieldsOperationUpdate,
			FieldsV1:  &metav1.FieldsV1{Raw: []byte(`{"f:metadata":{"f:labels":{"f:` + ownedLabel + `":{}}}}`)},
		},
		metav1.ManagedFieldsEntry{
			Manager:     "node-conditions",
			Operation:   metav1.ManagedFieldsOperationApply,
			Subresource: "status",
			FieldsV1:    &metav1.FieldsV1{Raw: []byte(`{"f:status":{}}`)},
		},
	)
	node.Status.Conditions = append(
		node.Status.Conditions,
		corev1.NodeCondition{Type: corev1.NodeConditionType(incidentv1alpha1.IncidentTypeNodeFailed), Status: "True"},
	)

	return node
}

// randomPod returns a random Pod with the label of the pod policies and the device annotation.
func randomPod() *corev1.Pod {
	pod := &corev1.Pod{}
	filler.Fill(pod)

	pod.Labels = map[string]string{podLabel: "trainer", "other": "x"}
	pod.Annotations = map[string]string{devices.PodDeviceAnnotationName: "{}", "other": "y"}

	return pod
}

// randomIncident returns an Incident with random values, the finalizers of the stages and a trace context.
func randomIncident() *incidentv1alpha1.Incident {
	incident := &incidentv1alpha1.Incident{}
	filler.Fill(incident)

	incident.Finalizers = append(incident.Finalizers, "example.com/hold", incidentv1alpha1.NodeConditionsFinalizer)
	incident.Annotations = map[string]string{tracing.Annotation: "00-0123-4567-01", "other": "z"}

	return incident
}

// randomValidationRequest returns a ValidationRequest with random values and a trace context.
func randomValidationRequest() *incidentv1alpha1.ValidationRequest {
	validationRequest := &incidentv1alpha1.ValidationRequest{}
	filler.Fill(validationRequest)

	validationRequest.Annotations = map[string]string{tracing.Annotation: "00-0123-4567-01", "other": "z"}

	return validationRequest
}

// randomOf returns 50 random objects of the kind of obj, with Nodes and Pods of each branch of their transforms.
func randomOf(obj client.Object) []client.Object {
	var objects []client.Object

	for i := range 50 {
		switch obj.(type) {
		case *corev1.Node:
			node := randomNode()

			if i%2 == 0 {
				node.Labels = map[string]string{quarantineLabel: "q", drainerLabel: "d", ownedLabel: "o", "other": "x"}
				node.Annotations = map[string]string{quarantineAnnotation: "n", "other": "y"}
			}

			objects = append(objects, node)
		case *corev1.Pod:
			pod := randomPod()

			if i%2 == 0 {
				pod.OwnerReferences = append(pod.OwnerReferences, metav1.OwnerReference{Kind: "DaemonSet", Name: "agent"})
			}

			if i%3 == 0 {
				pod.Labels[incidentv1alpha1.PreflightLabel] = "true"
				pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
					Name: GangConfigVolumeName,
					VolumeSource: corev1.VolumeSource{
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "peers"},
						},
					},
				})
			}

			objects = append(objects, pod)
		case *incidentv1alpha1.Incident:
			objects = append(objects, randomIncident())
		case *incidentv1alpha1.ValidationRequest:
			objects = append(objects, randomValidationRequest())
		case *incidentv1alpha1.RemediationRequest:
			remediationRequest := &incidentv1alpha1.RemediationRequest{}
			filler.Fill(remediationRequest)
			objects = append(objects, remediationRequest)
		case *incidentv1alpha1.DrainRequest:
			drainRequest := &incidentv1alpha1.DrainRequest{}
			filler.Fill(drainRequest)
			objects = append(objects, drainRequest)
		case *resourcev1.ResourceClaim:
			claim := &resourcev1.ResourceClaim{}
			filler.Fill(claim)
			objects = append(objects, claim)
		}
	}

	return objects
}

// byObjectOf returns the options of options for the kind of obj, or empty options when the kind has none of its own.
func byObjectOf(options ctrlcache.Options, obj client.Object) ctrlcache.ByObject {
	for key, byObject := range options.ByObject {
		if fmt.Sprintf("%T", key) == fmt.Sprintf("%T", obj) {
			return byObject
		}
	}

	return ctrlcache.ByObject{}
}

// transformOf returns the transform of options for obj, or nil when options have no transform of its own for obj.
func transformOf(options ctrlcache.Options, obj client.Object) toolscache.TransformFunc {
	return byObjectOf(options, obj).Transform
}

// kinds are the kinds of the cache that have a transform of their own.
var kinds = []client.Object{
	&corev1.Node{},
	&corev1.Pod{},
	&incidentv1alpha1.Incident{},
	&incidentv1alpha1.ValidationRequest{},
	&incidentv1alpha1.RemediationRequest{},
	&incidentv1alpha1.DrainRequest{},
	&resourcev1.ResourceClaim{},
}

// The one cache of the controller-manager, which keeps what any controller reads.
var _ = Describe("The cache of the controller-manager", func() {
	none := pruningKeys(nil, nil, nil)
	wholeRules := pruningKeys(nil, nil, []string{
		"node.metadata.labels.exists(k, k == 'x')",
		"size(node.metadata.managedFields) > 0",
	})

	It("keeps no managed fields of an object, also of a Node for the Node rules that read them", func() {
		cacheOptions := OptionsFor(*wholeRules, []string{podLabel}, gpuKinds)

		for _, kind := range kinds {
			for _, obj := range randomOf(kind) {
				kept, err := transformOf(cacheOptions, kind)(obj)
				Expect(err).NotTo(HaveOccurred())
				Expect(kept.(client.Object).GetManagedFields()).To(BeNil(), "a %T", kind)
			}
		}

		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:          "breaker",
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "quarantine"}},
			},
		}

		kept, err := OptionsFor(*none, nil, nil).DefaultTransform(configMap)
		Expect(err).NotTo(HaveOccurred())
		Expect(kept.(*corev1.ConfigMap).ManagedFields).To(BeNil(), "a kind with no transform of its own")
	})
})
