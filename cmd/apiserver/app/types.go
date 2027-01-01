package app

import (
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	componenttracing "k8s.io/component-base/tracing"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	aggregatedapiserver "github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/override"
	incidentserver "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	preflightwebhook "github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/webhook"
)

// openAPITitle is the title of the OpenAPI documents of the apiserver.
const openAPITitle = "API server of the accelerator health pipeline"

// serviceName is the service.name of the spans of the apiserver.
const serviceName = "accelerator-health-apiserver"

// completedConfig is the Config after Complete.
type completedConfig struct {
	// Options are the completed options of the apiserver.
	Options apiserveroptions.CompletedOptions

	// APIServer is the completed configuration of the generic API server.
	APIServer aggregatedapiserver.CompletedConfig

	// GRPC is the completed configuration of the gRPC server of the incident service.
	GRPC incidentserver.CompletedConfig

	// Client reads the policies, and writes the webhook entry and the custom resources, with no cache.
	Client client.Client

	// ClientConfig is the configuration of Client: the kube-apiserver, with the rate limit of the apiserver.
	ClientConfig *rest.Config

	// Nodes is the cache of the names and the UIDs of the Nodes, which the incident service reads.
	Nodes ctrlcache.Cache

	// Reviews creates the TokenReviews and the SubjectAccessReviews of the callers of the incident gRPC API.
	Reviews kubernetes.Interface

	// Policies are the PipelinePolicies at the start, for the skips of the incident service.
	Policies *pipelinepolicy.Policies

	// Overrides are the override rules of the incident service at the start, or nil for none.
	Overrides *override.Overrides

	// Preflight is the preflight webhook, with the Preflight rules and the ValidationTests at the start.
	Preflight *preflightwebhook.Webhook

	// Tracer starts the traces of the Report calls and of the writes of the Incidents.
	Tracer componenttracing.TracerProvider
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig comes from Complete.
	*completedConfig
}

// tokenReviewTimeout is the longest time of one TokenReview or SubjectAccessReview call: client-go sets no timeout.
// NVSentinel: platform-connectors/pkg/auth/validator.go: tokenReviewTimeout
const tokenReviewTimeout = 10 * time.Second

// Module names the process in the start line, and in each line of the JSON log format.
const Module = "apiserver"

// auditPruneHook is the name of the post-start hook that removes the old audit files of the gone pods each hour.
const auditPruneHook = "prune-audit-files"

// auditPrunePeriod is the time between two removals of the old audit files, after the removal at the start.
const auditPrunePeriod = time.Hour

// preflightHook is the name of the post-start hook that writes the entry of the preflight webhook.
const preflightHook = "write-preflight-webhook-entry"

// nodeCacheCheck is the name of the check of /readyz that fails until the first list of the Node cache.
const nodeCacheCheck = "node-cache"

// grpcServerCheck is the name of the check of /readyz that fails while the gRPC server does not serve.
const grpcServerCheck = "grpc"

// grpcStopHook is the name of the pre-shutdown hook of the generic server that stops the gRPC server.
const grpcStopHook = "stop-grpc-server"
