package cache

import (
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// testObjects selects the test objects of the validation controller: the objects with the label of the tests.
var testObjects = labels.NewSelector().Add(hasLabel(incidentv1alpha1.ValidationTestLabel))

// AddTestObjects adds the Jobs and the runner objects of runnerKinds of the tests in namespace, or in each namespace.
func AddTestObjects(options *ctrlcache.Options, namespace string, runnerKinds []schema.GroupVersionKind) {
	byObject := ctrlcache.ByObject{Label: testObjects}
	if namespace != "" {
		byObject.Namespaces = map[string]ctrlcache.Config{namespace: {}}
	}

	jobs := byObject
	jobs.Transform = jobTransform
	options.ByObject[&batchv1.Job{}] = jobs

	for _, runnerKind := range runnerKinds {
		runnerObject := &unstructured.Unstructured{}
		runnerObject.SetGroupVersionKind(runnerKind)
		options.ByObject[runnerObject] = byObject
	}
}

// jobTransform keeps of a test Job the fields that the validation controller reads.
func jobTransform(obj any) (any, error) {
	job, ok := obj.(*batchv1.Job)
	if !ok {
		return nil, fmt.Errorf("expected a Job, got %T", obj)
	}

	// needed by validation: the identity, the controller, the create, the deletion and the end of a test Job
	kept := &batchv1.Job{
		TypeMeta: job.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:              job.Name,
			Namespace:         job.Namespace,
			UID:               job.UID,
			ResourceVersion:   job.ResourceVersion,
			CreationTimestamp: job.CreationTimestamp,
			DeletionTimestamp: job.DeletionTimestamp.DeepCopy(),
			OwnerReferences:   job.OwnerReferences,
		},
		Status: batchv1.JobStatus{Conditions: job.Status.Conditions},
	}

	return kept, nil
}
