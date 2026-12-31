package audit

import (
	"context"
	"net"
	"net/http"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	auditinternal "k8s.io/apiserver/pkg/apis/audit"
	kubeaudit "k8s.io/apiserver/pkg/audit"
	authuser "k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// httpCodes are the HTTP status codes of the gRPC codes, as google/rpc/code.proto maps them.
var httpCodes = map[codes.Code]int32{
	codes.OK:                 http.StatusOK,
	codes.Canceled:           statusClientClosedRequest,
	codes.Unknown:            http.StatusInternalServerError,
	codes.InvalidArgument:    http.StatusBadRequest,
	codes.DeadlineExceeded:   http.StatusGatewayTimeout,
	codes.NotFound:           http.StatusNotFound,
	codes.AlreadyExists:      http.StatusConflict,
	codes.PermissionDenied:   http.StatusForbidden,
	codes.ResourceExhausted:  http.StatusTooManyRequests,
	codes.FailedPrecondition: http.StatusBadRequest,
	codes.Aborted:            http.StatusConflict,
	codes.OutOfRange:         http.StatusBadRequest,
	codes.Unimplemented:      http.StatusNotImplemented,
	codes.Internal:           http.StatusInternalServerError,
	codes.Unavailable:        http.StatusServiceUnavailable,
	codes.DataLoss:           http.StatusInternalServerError,
	codes.Unauthenticated:    http.StatusUnauthorized,
}

// auditor writes the event of each call to its sink, at the level of its policy.
type auditor struct {
	// policy decides the level of each event.
	policy kubeaudit.PolicyRuleEvaluator
	// sink gets each event.
	sink kubeaudit.Sink
}

// NewInterceptor returns an interceptor that writes one event of each call to sink, at the level of policy.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/endpoints/filters/audit.go: WithAudit
func NewInterceptor(policy kubeaudit.PolicyRuleEvaluator, sink kubeaudit.Sink) grpc.UnaryServerInterceptor {
	callAuditor := &auditor{policy: policy, sink: sink}

	return callAuditor.intercept
}

// intercept runs the call with its event in the context, and writes the event at the end of the call.
func (a *auditor) intercept(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	event := &auditinternal.Event{
		AuditID:    uuid.NewUUID(),
		RequestURI: info.FullMethod,
		Verb:       sharedtypes.ReportVerb,
		SourceIPs:  sourceIPs(ctx),
		UserAgent:  userAgent(ctx),
		ObjectRef: &auditinternal.ObjectReference{
			Resource:   sharedtypes.IncidentsResource,
			APIGroup:   incidentv1alpha1.GroupVersion.Group,
			APIVersion: incidentv1alpha1.GroupVersion.Version,
		},
		RequestReceivedTimestamp: metav1.NewMicroTime(time.Now()),
	}

	resp, err := handler(context.WithValue(ctx, eventKey{}, event), req)

	a.write(ctx, event, req, resp, err)

	return resp, err
}

// write completes the event of a call at the level of the policy, and writes it to the sink unless the policy omits it.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/endpoints/filters/audit.go: evaluatePolicyAndCreateAuditEvent
func (a *auditor) write(ctx context.Context, event *auditinternal.Event, req, resp any, err error) {
	config := a.policy.EvaluatePolicyRule(attributes(event))
	kubeaudit.ObservePolicyLevel(ctx, config.Level)

	levelNone := config.Level == auditinternal.LevelNone
	stageOmitted := slices.Contains(config.OmitStages, auditinternal.StageResponseComplete)

	if levelNone || stageOmitted {
		return
	}

	event.Level = config.Level
	event.Stage = auditinternal.StageResponseComplete
	event.StageTimestamp = metav1.NewMicroTime(time.Now())
	event.ResponseStatus = responseStatus(err)

	if config.Level.GreaterOrEqual(auditinternal.LevelRequest) {
		event.RequestObject = jsonObject(ctx, req)
	}

	if config.Level.GreaterOrEqual(auditinternal.LevelRequestResponse) && err == nil {
		event.ResponseObject = jsonObject(ctx, resp)
	}

	kubeaudit.ObserveEvent(ctx)
	a.sink.ProcessEvents(event)
}

// attributes returns the attributes of the event for the audit policy: the user, the verb and the Incident.
func attributes(event *auditinternal.Event) authorizer.Attributes {
	record := authorizer.AttributesRecord{
		Verb:            event.Verb,
		APIGroup:        event.ObjectRef.APIGroup,
		APIVersion:      event.ObjectRef.APIVersion,
		Resource:        event.ObjectRef.Resource,
		Name:            event.ObjectRef.Name,
		ResourceRequest: true,
	}

	if event.User.Username != "" {
		record.User = &authuser.DefaultInfo{Name: event.User.Username, Groups: event.User.Groups}
	}

	return record
}

// responseStatus returns the status of the reply: the gRPC code as an HTTP status code, and the reason and message.
func responseStatus(err error) *metav1.Status {
	reply := status.New(codes.OK, "")
	if err != nil {
		reply = status.Convert(err)
	}

	code := httpCodes[reply.Code()]

	if reply.Code() == codes.OK {
		return &metav1.Status{Code: code}
	}

	return &metav1.Status{
		Status:  metav1.StatusFailure,
		Message: reply.Message(),
		Reason:  metav1.StatusReason(reply.Code().String()),
		Code:    code,
	}
}

// jsonObject returns the message as JSON, or nil for no message or a message that does not encode.
func jsonObject(ctx context.Context, message any) *runtime.Unknown {
	protoMessage, ok := message.(proto.Message)
	if !ok {
		return nil
	}

	data, err := protojson.Marshal(protoMessage)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to encode a message of the audit event of a call")

		return nil
	}

	return &runtime.Unknown{Raw: data, ContentType: runtime.ContentTypeJSON}
}

// sourceIPs returns the IP address of the peer of the call, or none.
func sourceIPs(ctx context.Context) []string {
	caller, found := peer.FromContext(ctx)
	if !found || caller.Addr == nil {
		return nil
	}

	host, _, err := net.SplitHostPort(caller.Addr.String())
	if err != nil {
		return []string{caller.Addr.String()}
	}

	return []string{host}
}

// userAgent returns the user agent of the call, truncated to maxUserAgentLength.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/audit/request.go: maybeTruncateUserAgent
func userAgent(ctx context.Context) string {
	agents := metadata.ValueFromIncomingContext(ctx, "user-agent")
	if len(agents) == 0 {
		return ""
	}

	if len(agents[0]) > maxUserAgentLength {
		return agents[0][:maxUserAgentLength] + userAgentTruncateSuffix
	}

	return agents[0]
}

// LogUser records the authenticated user of the call: its name and its groups.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/audit/request.go: LogRequestMetadata
func LogUser(ctx context.Context, username string, groups []string) {
	if event, found := ctx.Value(eventKey{}).(*auditinternal.Event); found {
		event.User = authenticationv1.UserInfo{Username: username, Groups: groups}
	}
}

// LogNode records the node of the call: the name of its Incident.
func LogNode(ctx context.Context, nodeName string) {
	if event, found := ctx.Value(eventKey{}).(*auditinternal.Event); found {
		event.ObjectRef.Name = nodeName
	}
}

// AddAnnotation records an annotation of the event of the call.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/audit/context.go: AddAuditAnnotation
func AddAnnotation(ctx context.Context, key, value string) {
	event, found := ctx.Value(eventKey{}).(*auditinternal.Event)
	if !found {
		return
	}

	if event.Annotations == nil {
		event.Annotations = map[string]string{}
	}

	event.Annotations[key] = value
}
