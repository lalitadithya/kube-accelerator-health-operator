package app

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/randfill"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	drainercontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeconditions"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	revalidationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ttl"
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

// controllersOf returns the controllers of names, with the views of production and the Node keys of the rules.
func controllersOf(quarantineKeys, drainerKeys *nodecache.Keys, names ...string) map[string]*Controller {
	views := map[string]*Controller{
		options.Quarantine: {View: quarantinecontroller.CacheOptions(*quarantineKeys), NodeKeys: quarantineKeys},
		options.Drainer: {View: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}: {Transform: viewOf(&Controller{View: drainercontroller.CacheOptions(
				&evaluator.Sections{})}, &v1alpha1.Incident{})},
			&corev1.Node{}:              {Transform: informers.NodeTransform(*drainerKeys)},
			&corev1.Pod{}:               {Transform: informers.PodTransform(podLabel)},
			&resourcev1.ResourceClaim{}: {Transform: informers.ResourceClaimTransform},
		}}, NodeKeys: drainerKeys, PodLabelKeys: []string{podLabel}},
		options.Remediation:    {View: remediationcontroller.CacheOptions()},
		options.Revalidation:   {View: revalidationcontroller.CacheOptions()},
		options.Lifecycle:      {View: lifecycle.CacheOptions()},
		options.TTL:            {View: ttl.CacheOptions()},
		options.NodeConditions: {View: nodeconditions.CacheOptions()},
	}

	controllers := map[string]*Controller{}
	for _, name := range names {
		controllers[name] = views[name]
	}

	return controllers
}

// viewOf returns the transform of the view of controller for obj, or nil when the controller does not read obj.
func viewOf(controller *Controller, obj client.Object) toolscache.TransformFunc {
	for key, byObject := range controller.View.ByObject {
		if fmt.Sprintf("%T", key) == fmt.Sprintf("%T", obj) {
			return byObject.Transform
		}
	}

	return nil
}

// sharedOf returns the transform of the shared cache of controllers for obj.
func sharedOf(controllers map[string]*Controller, obj client.Object) toolscache.TransformFunc {
	return viewOf(&Controller{View: newSharedCache(controllers).options()}, obj)
}

// filler fills the objects of the specs with random values.
var filler = randfill.New().NilChance(0.2).NumElements(1, 3).Funcs(
	func(t *metav1.Time, c randfill.Continue) {
		*t = metav1.Unix(c.Int63n(1<<32), 0)
	},
	func(t **metav1.Time, c randfill.Continue) {
		if c.Bool() {
			*t = new(metav1.Unix(c.Int63n(1<<32), 0))
		}
	},
	func(r *runtime.RawExtension, c randfill.Continue) {
		*r = runtime.RawExtension{Raw: []byte(`{"key":"` + c.String(8) + `"}`)}
	},
)

// randomNode returns a random Node with the fields of the quarantine and the node condition controllers.
func randomNode(i int) *corev1.Node {
	node := &corev1.Node{}
	filler.Fill(node)

	if i%2 == 0 {
		node.Labels = map[string]string{quarantineLabel: "q", drainerLabel: "d", ownedLabel: "o", "other": "x"}
		node.Annotations = map[string]string{quarantineAnnotation: "n", "other": "y"}
	}

	node.ManagedFields = append(node.ManagedFields,
		metav1.ManagedFieldsEntry{Manager: quarantinecontroller.Name, Operation: metav1.ManagedFieldsOperationUpdate,
			FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:metadata":{"f:labels":{"f:` + ownedLabel + `":{}}}}`)}},
		metav1.ManagedFieldsEntry{Manager: nodeconditions.Name, Operation: metav1.ManagedFieldsOperationApply,
			Subresource: "status", FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:status":{}}`)}})
	node.Status.Conditions = append(node.Status.Conditions,
		corev1.NodeCondition{Type: corev1.NodeConditionType(v1alpha1.IncidentTypeNodeFailed), Status: "True"})

	return node
}

// randomPod returns a random Pod: a third of the pods are gang pods, and half of the pods belong to a DaemonSet.
func randomPod(i int) *corev1.Pod {
	pod := &corev1.Pod{}
	filler.Fill(pod)

	pod.Labels = map[string]string{podLabel: "trainer", "other": "x"}
	pod.Annotations = map[string]string{devices.PodDeviceAnnotationName: "{}", "other": "y"}

	if i%2 == 0 {
		pod.OwnerReferences = append(pod.OwnerReferences, metav1.OwnerReference{Kind: "DaemonSet", Name: "agent"})
	}

	if i%3 == 0 {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: gang.GangConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: "peers"}}}})
	}

	return pod
}

// randomIncident returns an Incident with random values, the finalizers of the stages and a trace context.
func randomIncident() *v1alpha1.Incident {
	incident := &v1alpha1.Incident{}
	filler.Fill(incident)

	incident.Finalizers = append(incident.Finalizers, v1alpha1.QuarantineFinalizer, v1alpha1.NodeConditionsFinalizer)
	incident.Annotations = map[string]string{tracing.Annotation: "00-0123-4567-01", "other": "z"}

	return incident
}

// randomValidationRequest returns a ValidationRequest with random values and a trace context.
func randomValidationRequest() *v1alpha1.ValidationRequest {
	request := &v1alpha1.ValidationRequest{}
	filler.Fill(request)

	request.Annotations = map[string]string{tracing.Annotation: "00-0123-4567-01", "other": "z"}

	return request
}

// randomOf returns 50 random objects of the kind of obj.
func randomOf(obj client.Object) []client.Object {
	var objects []client.Object

	for i := range 50 {
		switch obj.(type) {
		case *corev1.Node:
			objects = append(objects, randomNode(i))
		case *corev1.Pod:
			objects = append(objects, randomPod(i))
		case *v1alpha1.Incident:
			objects = append(objects, randomIncident())
		case *v1alpha1.ValidationRequest:
			objects = append(objects, randomValidationRequest())
		case *v1alpha1.RemediationRequest:
			request := &v1alpha1.RemediationRequest{}
			filler.Fill(request)
			objects = append(objects, request)
		case *resourcev1.ResourceClaim:
			claim := &resourcev1.ResourceClaim{}
			filler.Fill(claim)
			objects = append(objects, claim)
		}
	}

	return objects
}

// readByDrainer reports whether the drainer reads pod: the node index of the drainer holds it.
func readByDrainer(pod *corev1.Pod) bool {
	return pod.Spec.NodeName != "" && !informers.IsDaemonSetOwned(pod.OwnerReferences)
}

// expectSameViews checks that each controller of names reads each object of the shared cache as from its own cache.
func expectSameViews(quarantineKeys, drainerKeys *nodecache.Keys, names ...string) {
	GinkgoHelper()

	controllers := controllersOf(quarantineKeys, drainerKeys, names...)

	for _, kind := range []client.Object{&corev1.Node{}, &corev1.Pod{}, &v1alpha1.Incident{},
		&v1alpha1.ValidationRequest{}, &v1alpha1.RemediationRequest{}, &resourcev1.ResourceClaim{}} {
		shared := sharedOf(controllers, kind)

		for name, controller := range controllers {
			view := viewOf(controller, kind)
			if view == nil {
				continue
			}

			Expect(shared).NotTo(BeNil(), "the shared cache has no transform of %T for %s", kind, name)

			for _, obj := range randomOf(kind) {
				kept, err := shared(obj.DeepCopyObject())
				Expect(err).NotTo(HaveOccurred())

				if pod, ok := kept.(*corev1.Pod); ok && name == options.Drainer && !readByDrainer(pod) {
					Expect(readByDrainer(obj.(*corev1.Pod))).To(BeFalse(), "the index lost a pod of %v", names)

					continue
				}

				want, err := view(obj.DeepCopyObject())
				Expect(err).NotTo(HaveOccurred())

				got, err := view(kept)
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(Equal(want), "%s reads another %T from the shared cache of %v", name, kind, names)
			}
		}
	}
}

// The view of each controller of the shared cache, which must give the same fields as the own cache of the controller.
var _ = Describe("The shared cache of the controllers", func() {
	none := pruningKeys(nil, nil, nil)
	labels := pruningKeys([]string{quarantineLabel}, []string{quarantineAnnotation}, nil)
	labelRule := pruningKeys(nil, nil, []string{"node.metadata.labels['" + drainerLabel + "'] == 'd'"})
	wholeRule := pruningKeys(nil, nil, []string{"node.metadata.labels.exists(k, k == 'x')"})
	managedFieldsRule := pruningKeys(nil, nil, []string{"size(node.metadata.managedFields) > 0"})

	DescribeTable("gives each controller the fields of its own view of each object",
		func(quarantineKeys, drainerKeys *nodecache.Keys) {
			expectSameViews(quarantineKeys, drainerKeys, options.ControllerNames...)

			for _, name := range options.ControllerNames {
				expectSameViews(quarantineKeys, drainerKeys, name)
			}

			expectSameViews(quarantineKeys, drainerKeys, options.Quarantine, options.Drainer)
			expectSameViews(quarantineKeys, drainerKeys, options.TTL, options.NodeConditions)
			expectSameViews(quarantineKeys, drainerKeys, options.Revalidation, options.Lifecycle)
			expectSameViews(quarantineKeys, drainerKeys, options.Drainer, options.Lifecycle)
		},
		Entry("with no Node rule", labels, none),
		Entry("with a Node rule of the drainer that reads a label", labels, labelRule),
		Entry("with a Node rule of the quarantine that reads each label", wholeRule, none),
		Entry("with Node rules of both that read each label and the managed fields", wholeRule, managedFieldsRule),
	)

	It("keeps no managed fields of an object, also of a Node for the Node rules that read them", func() {
		sets := [][]string{options.ControllerNames}
		for _, name := range options.ControllerNames {
			sets = append(sets, []string{name})
		}

		for _, kind := range []client.Object{&corev1.Node{}, &corev1.Pod{}, &v1alpha1.Incident{},
			&v1alpha1.ValidationRequest{}, &v1alpha1.RemediationRequest{}, &resourcev1.ResourceClaim{}} {
			for _, names := range sets {
				shared := sharedOf(controllersOf(wholeRule, managedFieldsRule, names...), kind)
				if shared == nil {
					continue
				}

				for _, obj := range randomOf(kind) {
					kept, err := shared(obj)
					Expect(err).NotTo(HaveOccurred())
					Expect(kept.(client.Object).GetManagedFields()).To(BeNil(), "a %T of %v", kind, names)
				}
			}
		}

		configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "breaker",
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: quarantinecontroller.Name}}}}

		kept, err := newSharedCache(controllersOf(none, none, options.ControllerNames...)).options().
			DefaultTransform(configMap)
		Expect(err).NotTo(HaveOccurred())
		Expect(kept.(*corev1.ConfigMap).ManagedFields).To(BeNil(), "a kind with no transform of its own")
	})

	It("keeps a DaemonSet pod out of the node index, also a gang pod that the gang reconciler reads", func() {
		controllers := controllersOf(none, none, options.Drainer, options.Lifecycle)
		shared := sharedOf(controllers, &corev1.Pod{})

		for i := range 6 {
			pod := randomPod(i)
			pod.Spec.NodeName = "node-1"

			kept, err := shared(pod)
			Expect(err).NotTo(HaveOccurred())
			Expect(readByDrainer(kept.(*corev1.Pod))).To(Equal(i%2 != 0), "pod %d", i)
		}
	})

	It("keeps no stage section of a controller that does not run", func() {
		kept, err := sharedOf(controllersOf(none, none, options.TTL), &v1alpha1.Incident{})(randomIncident())
		Expect(err).NotTo(HaveOccurred())

		status := kept.(*v1alpha1.Incident).Status
		Expect(status.Quarantine).To(BeNil())
		Expect(status.Drain).To(BeNil())
		Expect(status.Remediation).To(BeNil())
		Expect(status.Revalidation).To(BeNil())
	})
})
