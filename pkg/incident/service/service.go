package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/override"
	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// ErrRefused means that the check of the service refuses the Incident after the call: the reply is FailedPrecondition.
var ErrRefused = fmt.Errorf("the Incident refuses the call: %w", sharederrors.ErrRefused)

// IncidentService serves the IncidentServiceV1 gRPC API.
type IncidentService struct {
	incidentv1.UnimplementedIncidentServiceV1Server

	// incidents sends the read, the create and the applies of the Incidents, and sends no request again after a 429.
	incidents rest.Interface

	// incidentKind is the kind of the Incidents in the API group of incidents.
	incidentKind schema.GroupVersionKind

	// reports creates the IncidentReports: the client of the Incidents, or of the API server of the history.
	reports client.Client

	// nodes reads the metadata of the Nodes, from the Node cache of the apiserver.
	nodes client.Reader

	// history tells whether the service creates the IncidentReports.
	history bool

	// historyWait is the longest time that a call waits for its history after the write of its Incident.
	historyWait time.Duration

	// policies are the PipelinePolicies that the service read at its start, or nil to drop no impact.
	policies *pipelinepolicy.Policies

	// aggregate are the policies of each entry type with a rule that can need more than one incident of an entry.
	aggregate map[incidentv1alpha1.IncidentType][]string

	// tracer starts the span of each write of an Incident (see startWrite).
	tracer trace.Tracer

	// overrides are the override rules that the service applies at the start of each call, or nil for none.
	overrides *override.Overrides
}

// WithReports sets the client that creates the IncidentReports, when they live elsewhere than the Incidents.
func WithReports(reports client.Client) Option {
	return func(incidentService *IncidentService) {
		incidentService.reports = client.WithFieldOwner(reports, sharedtypes.IncidentService)
	}
}

// WithOverrides sets the override rules that the service applies at the start of each call, or nil for none.
func WithOverrides(overrides *override.Overrides) Option {
	return func(incidentService *IncidentService) {
		incidentService.overrides = overrides
	}
}

// NewIncidentService returns an IncidentService of the clients and the rules, or the error of a rule at the start.
func NewIncidentService(
	ctx context.Context,
	apiClient client.Client,
	incidentsConfig *rest.Config,
	nodes client.Reader,
	history bool,
	policies *pipelinepolicy.Policies,
	options ...Option,
) (*IncidentService, error) {
	RegisterMetrics()

	incidentKind, err := apiutil.GVKForObject(&incidentv1alpha1.Incident{}, apiClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of the Incidents: %w", err)
	}

	httpClient, err := rest.HTTPClientFor(incidentsConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the HTTP client of the Incidents: %w", err)
	}

	codecs := serializer.NewCodecFactory(apiClient.Scheme())

	incidents, err := apiutil.RESTClientForGVK(incidentKind, true, false, incidentsConfig, codecs, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create the REST client of the Incidents: %w", err)
	}

	incidentService := &IncidentService{
		historyWait:  defaultHistoryWait,
		incidents:    incidents,
		incidentKind: incidentKind,
		reports:      client.WithFieldOwner(apiClient, sharedtypes.IncidentService),
		nodes:        nodes,
		history:      history,
		policies:     policies,
		aggregate:    map[incidentv1alpha1.IncidentType][]string{},
		tracer:       noTracer,
	}

	for _, option := range options {
		option(incidentService)
	}

	if policies == nil {
		return incidentService, nil
	}

	for _, entryType := range entryTypes {
		names, err := pipelinepolicy.AggregatePolicies(ctx, policies, entryType)
		if err != nil {
			return nil, fmt.Errorf("failed to evaluate the PipelinePolicies for the entry type %s: %w", entryType, err)
		}

		if len(names) > 0 {
			incidentService.aggregate[entryType] = names
			klog.InfoS("The service keeps each unresolved impact of the entry type: a rule can need more than one "+
				"impact of an entry",
				"entryType", entryType,
				"policies", names)
		}
	}

	return incidentService, nil
}

// Report writes a call and its history: OK, the code of writeCode, or the code of the end of the call.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: batchFailure
func (s *IncidentService) Report(ctx context.Context, call *incidentv1.Incidents) (*emptypb.Empty, error) {
	caller := authn.CallerFromContext(ctx)
	nodeName := caller.Node
	agent := caller.Agent

	ctx = klog.NewContext(ctx, klog.FromContext(ctx).WithValues("node", nodeName, "agent", agent))

	incidents, rules, err := s.applyOverrides(ctx, nodeName, agent, call.GetIncidents())
	if err != nil {
		klog.FromContext(ctx).Error(err, "Call not acknowledged")

		return nil, err
	}

	incidentsReceived.Add(float64(len(incidents)))

	historyCtx, stopHistory := context.WithCancelCause(ctx)
	defer stopHistory(nil)

	history := s.startHistory(historyCtx, nodeName, agent, incidents, rules)
	err = s.processIncidents(ctx, nodeName, agent, incidents)

	s.awaitHistory(history, stopHistory)

	callEnded := err != nil && ctx.Err() != nil
	if callEnded {
		klog.FromContext(ctx).V(2).Info("The call ended before its write", "err", err)

		return nil, status.FromContextError(ctx.Err()).Err()
	}

	if err != nil {
		incidentWrites.WithLabelValues(writeError(err)).Inc()
		klog.FromContext(ctx).Error(err, "Call not acknowledged")

		if apierrors.IsTooManyRequests(err) {
			return nil, status.Errorf(
				codes.Unavailable,
				"failed to write the Incident: the kube-apiserver has too many requests: %v",
				err,
			)
		}

		return nil, status.Errorf(writeCode(err), "failed to write the Incident: %v", err)
	}

	return &emptypb.Empty{}, nil
}

// writeCode returns the code of a write that failed with err: Unavailable only for a failure that a retry can pass.
func writeCode(err error) codes.Code {
	switch {
	case errors.Is(err, sharederrors.ErrRefused), apierrors.IsInvalid(err):
		return codes.FailedPrecondition
	case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
		return codes.Internal
	default:
		return codes.Unavailable
	}
}

// applyOverrides returns the incidents of a call after the override rules, the rule of each copy, or the refusal.
func (s *IncidentService) applyOverrides(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
) ([]*incidentv1.Incident, map[*incidentv1.Incident]string, error) {
	if s.overrides == nil {
		return incidents, nil, nil
	}

	overridden, rules, err := s.overrides.Apply(ctx, nodeName, agent, incidents)

	callEnded := err != nil && ctx.Err() != nil
	if callEnded {
		return nil, nil, status.FromContextError(ctx.Err()).Err()
	}

	if err != nil {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "failed to apply the override rules: %v", err)
	}

	if err := incidentvalidation.CheckOverridden(nodeName, agent, overridden); err != nil {
		return nil, nil, status.Errorf(
			codes.FailedPrecondition,
			"failed to check the call after the override rules: %s",
			status.Convert(err).Message(),
		)
	}

	return overridden, rules, nil
}
