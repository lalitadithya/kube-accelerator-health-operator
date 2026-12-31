package webhook

import (
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
)

// FieldManager is the field manager of the writes of the entry, the same for each apiserver replica.
const FieldManager = "preflight-webhook"

// The match conditions that the apiserver adds to the entry of its template.
const (
	// NamespacesCondition is the name of the match condition of the namespaces of the Preflight rules.
	NamespacesCondition = "preflight-namespaces"
	// DevicesCondition is the name of the match condition of a pod with an extended resource or a resource claim.
	DevicesCondition = "preflight-devices"
	// DevicesExpression is the CEL expression of DevicesCondition: the test of devicePodResources on the pod.
	DevicesExpression = "object.spec.containers.exists(c, has(c.resources) && " +
		"((has(c.resources.limits) && c.resources.limits.exists(r, " + extendedResource + ")) || " +
		"(has(c.resources.requests) && c.resources.requests.exists(r, " + extendedResource + ")))) || " +
		"(has(object.spec.resourceClaims) && size(object.spec.resourceClaims) > 0)"
	// extendedResource is the CEL test of isExtendedResourceName on the resource name r.
	extendedResource = "r.contains('/') && !r.contains('kubernetes.io/') && !r.startsWith('requests.')"
)

// The waits between two writes of the entry.
const (
	// firstRetry is the wait after the first failure.
	firstRetry = time.Second
	// maxRetry is the longest wait.
	maxRetry = time.Minute
)

// patchOpAdd is the JSON Patch (RFC 6902) "add" operation.
// NVSentinel: preflight/pkg/webhook/injector.go: patchOpAdd
const patchOpAdd = "add"

// hashLength is the number of hexadecimal characters of the hash of a test in the name of a template volume.
const hashLength = 8

// GangContext is the gang of a pod: the rule that found it, its ID, its ConfigMap, its PodGroup and the checks.
// NVSentinel: preflight/pkg/webhook/injector.go: GangContext
type GangContext struct {
	// Rule is the Preflight rule of the pod, with its gang discovery.
	Rule lifecyclepolicy.Rule
	// GangID is the ID of the gang.
	GangID string
	// ConfigMapName is the name of the gang ConfigMap, which the gang volume mounts.
	ConfigMapName string
	// PodGroup is the name of the PodGroup of the gang.
	PodGroup string
	// CheckNames are the names of the checks of the pod, in order, with commas.
	CheckNames string
}

// PatchOperation is one operation of a JSON Patch (RFC 6902).
// NVSentinel: preflight/pkg/webhook/injector.go: PatchOperation
type PatchOperation struct {
	// Op is the operation, such as add.
	Op string `json:"op"`
	// Path is the JSON pointer of the field of the operation.
	Path string `json:"path"`
	// Value is the value of the operation.
	Value any `json:"value,omitempty"`
}

// Name is the name of the webhook in the logs.
const Name = "preflight"

// Path is the path of the webhook on the secure port of the apiserver.
const Path = "/preflight/mutate"

// test is a ValidationTest as the webhook adds it to a pod: its Pod template, and its two glob lists.
type test struct {
	// name is the name of the ValidationTest.
	name string
	// template is the spec of the Pod template, with a name of its own for each volume.
	template corev1.PodSpec
	// envPatterns are the glob patterns of the names of the workload variables that the checks copy.
	envPatterns []string
	// volumeMountPatterns are the glob patterns of the names of the workload volume mounts that the checks copy.
	volumeMountPatterns []string
}
