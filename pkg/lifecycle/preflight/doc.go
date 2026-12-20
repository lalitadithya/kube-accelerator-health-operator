// Package preflight implements the preflight webhook of the lifecycle stage.
//
// The webhook ports the preflight of NVSentinel. The full admission webhook changes the pods of a workload before they
// start. It adds the tests of the Preflight rules of the LifecyclePolicies, and the gang volume to the pods of a gang.
// This scaffold admits each pod unchanged, and no MutatingWebhookConfiguration sends pods to it yet.
//
// The apiserver serves the webhook at Path on its secure port, because each API of the pipeline is in the apiserver.
// Unlike NVSentinel, the webhook answers a body that it cannot decode with the HTTP status 200. Its AdmissionReview
// denies the request with the code 400.
//
// The specs test the handler alone, with no API server. The specs of cmd/apiserver/app check that the apiserver serves
// the webhook, and that the kube-apiserver calls it.
package preflight
