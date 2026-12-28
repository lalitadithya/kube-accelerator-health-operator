package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// runnerKind is the kind of the resource of a test runner of the specs.
var runnerKind = schema.GroupVersionKind{Group: "tests.example.com", Version: "v1alpha1", Kind: "TestRun"}

// testJob returns a test Job with each field that the transform of the Jobs keeps or drops.
func testJob() *batchv1.Job {
	deletionTimestamp := metav1.NewTime(time.Now().Add(-time.Minute))

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "vr-basic-1",
			Namespace:         "tests",
			UID:               "job-uid",
			ResourceVersion:   "7",
			Labels:            map[string]string{incidentv1alpha1.ValidationTestLabel: "true"},
			Annotations:       map[string]string{"example.com/note": "discard"},
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
			DeletionTimestamp: &deletionTimestamp,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: incidentv1alpha1.GroupVersion.String(),
				Kind:       "ValidationRequest",
				Name:       "vr",
				UID:        "vr-uid",
				Controller: new(true),
			}},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "validation"}},
		},
		Spec: batchv1.JobSpec{BackoffLimit: new(int32(0))},
		Status: batchv1.JobStatus{
			Active: 1,
			Conditions: []batchv1.JobCondition{{
				Type:    batchv1.JobFailed,
				Status:  corev1.ConditionTrue,
				Reason:  "DeadlineExceeded",
				Message: "Job was active longer than specified deadline",
			}},
		},
	}
}

var _ = Describe("The test objects of the validation controller, which the cache selects by their label", func() {
	It("keeps of a test Job its identity, its controller, its create, its deletion and its conditions, and selects "+
		"the Jobs and the runner objects of the namespace of the tests by their label",
		func() {
			job := testJob()

			kept, err := jobTransform(job.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(kept).To(Equal(&batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:              job.Name,
					Namespace:         job.Namespace,
					UID:               job.UID,
					ResourceVersion:   job.ResourceVersion,
					CreationTimestamp: job.CreationTimestamp,
					DeletionTimestamp: job.DeletionTimestamp,
					OwnerReferences:   job.OwnerReferences,
				},
				Status: batchv1.JobStatus{Conditions: job.Status.Conditions},
			}))

			options := OptionsFor(nodecache.NewPruningKeys(), nil, nil)
			AddTestObjects(&options, "tests", []schema.GroupVersionKind{runnerKind})

			runnerObject := &unstructured.Unstructured{}
			runnerObject.SetGroupVersionKind(runnerKind)

			for _, testObject := range []client.Object{&batchv1.Job{}, runnerObject} {
				selection := byObjectOf(options, testObject)
				Expect(selection.Label.Matches(labels.Set{incidentv1alpha1.ValidationTestLabel: "true"})).
					To(BeTrue(), "a test object of a %T", testObject)
				Expect(selection.Label.Matches(labels.Set{"app": "trainer"})).To(BeFalse(), "another %T", testObject)
				Expect(selection.Namespaces).To(HaveKey("tests"), "the namespace of a %T", testObject)
			}
		})
})
