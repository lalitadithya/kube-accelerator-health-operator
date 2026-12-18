// Package preflight implements the preflight checks of the lifecycle stage, as
// the preflight of NVSentinel does. The full admission webhook changes the
// pods. It adds the tests of the Preflight rules of the LifecyclePolicies to
// the pods of a workload before they start. It also adds the gang volume to
// the pods of a gang. This scaffold admits each pod unchanged. No
// MutatingWebhookConfiguration sends pods to it yet. The apiserver serves it:
// each API of the pipeline is in the apiserver.
package preflight

import (
	"context"
	"net/http"

	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// Name is the name of the webhook in the logs.
const Name = "preflight"

// Path is the path of the webhook on the secure port of the apiserver.
const Path = "/preflight/mutate"

// Webhook admits the pods of the workloads for their preflight checks.
type Webhook struct{}

// NewWebhook returns the preflight webhook.
func NewWebhook() *Webhook {
	return &Webhook{}
}

// Handler returns the HTTP handler of the webhook. It reads an AdmissionReview
// and writes the answer. The apiserver serves it at Path.
func (w *Webhook) Handler() http.Handler {
	return &admission.Webhook{Handler: w}
}

// Handle admits a pod unchanged. It adds no check yet.
func (w *Webhook) Handle(ctx context.Context, req admission.Request) admission.Response {
	klog.FromContext(ctx).V(2).Info("Admitting Pod", "webhook", Name, "namespace", req.Namespace, "name", req.Name,
		"operation", req.Operation)

	return admission.Allowed("")
}
