package validation

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	internalvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	incidentaudit "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/audit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// deviceIdentifier is the format of the ID and of the name of a device: letters, digits, and the characters . _ : - /.
var deviceIdentifier = regexp.MustCompile(`^[A-Za-z0-9._:/-]+$`)

// The errors of an incident that the validation refuses.
var (
	// errNodeGroup is the error of a node group, as the scope of an impact or of a step: the reply is Unimplemented.
	errNodeGroup = fmt.Errorf("node groups are not implemented: %w", sharederrors.ErrUnsupported)

	// errNoImpact is the error of an incident with no impact.
	errNoImpact = fmt.Errorf("the incident has no impact: %w", sharederrors.ErrInvalid)

	// errNoAction is the error of a CRITICAL or WARNING incident with no step that has an action.
	errNoAction = fmt.Errorf(
		"a CRITICAL or WARNING incident needs a recovery step with an action: %w",
		sharederrors.ErrInvalid,
	)

	// errInfoOnly is the error of an incident that is not INFO, from a caller whose Role allows only INFO incidents.
	errInfoOnly = fmt.Errorf("the Role of the caller allows only INFO incidents: %w", sharederrors.ErrForbidden)
)

// NewInterceptor returns the interceptor that checks each incident of a call.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: ApplyEventDefaultsAndValidate
func NewInterceptor() grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		call, _ := req.(*incidentv1.Incidents)

		caller := authn.CallerFromContext(ctx)
		if err := checkCall(caller, call.GetIncidents()); err != nil {
			refusals.WithLabelValues(status.Code(err).String()).Inc()

			if status.Code(err) == codes.PermissionDenied {
				incidentaudit.AddAnnotation(ctx, incidentaudit.DecisionAnnotation, incidentaudit.DecisionForbid)
			}

			logger := klog.FromContext(ctx)
			logger.V(2).Info("Refused an invalid call", "node", caller.Node, "err", err)

			return nil, err
		}

		return handler(ctx, req)
	}
}

// CheckOverridden checks a call after the override rules of the incident service with each check but the Role check.
func CheckOverridden(nodeName, agent string, incidents []*incidentv1.Incident) error {
	return checkCall(&authn.Caller{Node: nodeName, Agent: agent}, incidents)
}

// checkCall checks the size of a call, then each incident, also INFO and dry runs, and returns the first refusal.
func checkCall(caller *authn.Caller, incidents []*incidentv1.Incident) error {
	if err := checkSize(incidents); err != nil {
		return err
	}

	var checked []*incidentv1.Incident

	for _, incident := range incidents {
		err := checkStatus(caller.Subresource, incident)
		if err == nil {
			err = checkIncident(caller.Node, caller.Agent, incident)
		}

		if err == nil {
			err = checkRepeats(caller.Node, checked, incident)
		}

		if err != nil {
			code := codes.InvalidArgument

			switch {
			case errors.Is(err, sharederrors.ErrUnsupported):
				code = codes.Unimplemented
			case errors.Is(err, sharederrors.ErrForbidden):
				code = codes.PermissionDenied
			}

			return status.Errorf(code, "incident %q: %v", incident.GetReason(), err)
		}

		checked = append(checked, incident)
	}

	return nil
}

// checkSize refuses with InvalidArgument a call over a count or a size limit, before a conversion of an incident.
func checkSize(incidents []*incidentv1.Incident) error {
	if len(incidents) > MaxIncidents {
		return status.Errorf(
			codes.InvalidArgument,
			"the call has %d incidents, and a call can have at most %d",
			len(incidents),
			MaxIncidents,
		)
	}

	for _, incident := range incidents {
		if err := checkIncidentSize(incident); err != nil {
			return status.Errorf(codes.InvalidArgument, "incident %q: %v", incident.GetReason(), err)
		}
	}

	return nil
}

// checkIncidentSize returns the first count of incident over its limit, and the first measurement over its size.
func checkIncidentSize(incident *incidentv1.Incident) error {
	counts := []struct {
		items string
		count int
		limit int
	}{
		{items: "impacts", count: len(incident.GetImpact()), limit: MaxImpacts},
		{items: "recovery steps", count: len(incident.GetRemediationLadder()), limit: internalvalidation.MaxSteps},
		{items: "validation tests", count: len(incident.GetValidationTests()), limit: internalvalidation.MaxTests},
		{items: "measurements", count: len(incident.GetMeasurements()), limit: internalvalidation.MaxMeasurements},
	}

	for _, count := range counts {
		if count.count > count.limit {
			return fmt.Errorf(
				"the incident has %d %s, and an incident can have at most %d",
				count.count,
				count.items,
				count.limit,
			)
		}
	}

	measurements := incident.GetMeasurements()

	for _, key := range slices.Sorted(maps.Keys(measurements)) {
		if len(key) > internalvalidation.MaxTokenLength {
			return fmt.Errorf(
				"the key of a measurement has %d bytes, and a key can have at most %d",
				len(key),
				internalvalidation.MaxTokenLength,
			)
		}

		encodedSize := len(measurements[key].GetTypeUrl()) + len(measurements[key].GetValue())
		if encodedSize > MaxEncodedMeasurementBytes {
			return fmt.Errorf(
				"the measurement %q has %d encoded bytes, and a measurement can have at most %d",
				key,
				encodedSize,
				MaxEncodedMeasurementBytes,
			)
		}
	}

	return nil
}

// checkStatus returns errInfoOnly for an incident that is not INFO, when the subresource of the call is self-info.
func checkStatus(subresource sharedtypes.Subresource, incident *incidentv1.Incident) error {
	infoOnlyCaller := subresource == sharedtypes.SubresourceSelfInfo
	infoIncident := incident.GetStatus() == incidentv1.IncidentStatus_INFO

	if infoOnlyCaller && !infoIncident {
		return errInfoOnly
	}

	return nil
}

// checkIncident checks one incident: no node group, its report, a step with an action, and each of its impacts.
func checkIncident(nodeName, agent string, incident *incidentv1.Incident) error {
	for _, impact := range incident.GetImpact() {
		if impact.GetScope() == incidentv1.ScopeType_NODE_GROUP {
			return errNodeGroup
		}
	}

	for _, step := range incident.GetRemediationLadder() {
		if step.GetScope() == incidentv1.ScopeType_NODE_GROUP {
			return errNodeGroup
		}
	}

	if err := checkReport(nodeName, agent, incident); err != nil {
		return err
	}

	if err := checkLadder(incident); err != nil {
		return fmt.Errorf("failed to check the recovery ladder: %w", err)
	}

	if len(incident.GetImpact()) == 0 {
		return errNoImpact
	}

	for _, impact := range incident.GetImpact() {
		if err := checkImpact(nodeName, impact); err != nil {
			return fmt.Errorf(
				"failed to check the impact %s %s: %w",
				impact.GetComponentKind(),
				convert.Identifier(impact),
				err,
			)
		}
	}

	return nil
}

// checkReport builds the IncidentReport of the incident of the agent for the node, and checks it.
func checkReport(nodeName, agent string, incident *incidentv1.Incident) error {
	report, err := convert.IncidentReport(nodeName, agent, incident)
	if err != nil {
		return fmt.Errorf("failed to build the IncidentReport of the incident: %w", err)
	}

	if errs := internalvalidation.ValidateIncidentReport(report); len(errs) > 0 {
		return fmt.Errorf("failed to check the IncidentReport of the incident: %w", errs.ToAggregate())
	}

	return nil
}

// checkLadder returns errNoAction for a CRITICAL or WARNING incident with no step that has an action.
func checkLadder(incident *incidentv1.Incident) error {
	switch incident.GetStatus() {
	case incidentv1.IncidentStatus_CRITICAL, incidentv1.IncidentStatus_WARNING:
	case incidentv1.IncidentStatus_INCIDENT_STATUS_UNKNOWN, incidentv1.IncidentStatus_RESOLVED,
		incidentv1.IncidentStatus_INFO:
		return nil
	}

	for _, step := range incident.GetRemediationLadder() {
		if step.GetSuggestedAction() != "" {
			return nil
		}
	}

	return errNoAction
}

// checkImpact checks an impact that the report check accepted: a device by its ID or name, or the node of the call.
func checkImpact(nodeName string, impact *incidentv1.Impact) error {
	kind := impact.GetComponentKind()
	id := convert.Identifier(impact)

	switch {
	case impact.GetLabel() != "":
		return fmt.Errorf("a label names a group of nodes: %w", sharederrors.ErrInvalid)
	case impact.GetScope() != incidentv1.ScopeType_NODE:
		return checkDevice(kind, id)
	case kind != incidentv1.ComponentKindNode:
		return fmt.Errorf(
			"an impact with the scope NODE has the component kind %s, not %q",
			incidentv1.ComponentKindNode,
			kind,
		)
	case id != nodeName:
		return fmt.Errorf("an impact with the scope NODE names the node %q of the call, not %q", nodeName, id)
	default:
		return nil
	}
}

// checkDevice checks the kind and the ID or the name of the device of an impact with the scope DEVICE.
func checkDevice(kind, id string) error {
	switch {
	case kind == incidentv1.ComponentKindNode:
		return fmt.Errorf("an impact with the scope DEVICE has a device kind, not %s", incidentv1.ComponentKindNode)
	case id == "":
		return fmt.Errorf("the impact of the %s names no device", kind)
	case !deviceIdentifier.MatchString(id):
		return fmt.Errorf(
			"the ID or the name of the %s has a character that is not a letter, a digit, or one of . _ : - /",
			kind,
		)
	case strings.Contains(id, ".."):
		return fmt.Errorf("the ID or the name of the %s has \"..\", which a path reads as the parent folder", kind)
	default:
		return nil
	}
}

// checkRepeats refuses an incident after the earlier ones of its call: a status of a reason twice, or an entity twice.
func checkRepeats(nodeName string, earlier []*incidentv1.Incident, incident *incidentv1.Incident) error {
	reason := incident.GetReason()
	incidentStatus := incident.GetStatus()
	entities := entitiesOf(nodeName, incident)

	var seen []incidentv1alpha1.EntitySelector

	for _, entity := range entities {
		if slices.Contains(seen, entity) {
			return fmt.Errorf(
				"the reason %s names %s %s twice",
				reason,
				entity.Kind,
				entity.Match,
			)
		}

		seen = append(seen, entity)
	}

	for _, other := range earlier {
		if other.GetReason() != reason {
			continue
		}

		if other.GetStatus() == incidentStatus {
			return fmt.Errorf("the reason %s has a second incident with the status %s", reason, incidentStatus)
		}

		for _, entity := range entities {
			if slices.Contains(entitiesOf(nodeName, other), entity) {
				return fmt.Errorf("the reason %s names %s %s in two incidents", reason, entity.Kind, entity.Match)
			}
		}
	}

	return nil
}

// entitiesOf returns the entity of each impact of an incident, in order.
func entitiesOf(nodeName string, incident *incidentv1.Incident) []incidentv1alpha1.EntitySelector {
	entities := make([]incidentv1alpha1.EntitySelector, 0, len(incident.GetImpact()))

	for _, impact := range incident.GetImpact() {
		entities = append(entities, convert.Entity(nodeName, impact))
	}

	return entities
}
