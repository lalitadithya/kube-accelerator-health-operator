package controller

import (
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "ValidationReconcileFailed"

// decision is the decision of step 2: the ValidationRequest with its decided status, and the actions of step 3.
type decision struct {
	// request is the ValidationRequest with the decided status.
	request *incidentv1alpha1.ValidationRequest
	// err is the error of a test group whose test object step 2 could not read.
	err error
	// cleanup are the test objects of the attempts that the stored status ended: step 3 deletes them.
	cleanup []*unstructured.Unstructured
	// groupsToStart are the names of the test groups whose next attempt step 3 starts.
	groupsToStart []string
}

// groupNameSuffix separates the tests and the index in the name of a test group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: groupNameSuffix
const groupNameSuffix = "-group-"

// nodeGroupsUnsupported is the message of the result of a test on a node group.
const nodeGroupsUnsupported = "the validation controller tests only nodes yet, not node groups"

// nodeState is what one reconcile knows of a node: whether it exists, and the first readiness criterion that it misses.
type nodeState struct {
	// exists tells that the node exists.
	exists bool
	// failedCriterion is the first readiness criterion that the node misses, or empty.
	failedCriterion string
}

// maxMessageLength is the most bytes of the message of a result, so that the results of many targets fit in a request.
const maxMessageLength = 1024

// testReport is the result of an attempt: its outcome, and the message of the outcome.
type testReport struct {
	// outcome is the outcome of the attempt.
	outcome incidentv1alpha1.ValidationOutcome
	// message is the message of the outcome.
	message string
}

// cacheLagLimit is the longest time after its create in which a test object that the cache lacks still runs.
const cacheLagLimit = time.Minute
