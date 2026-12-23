package grpcvalidation

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// The limits of a call.
const (
	// MaxIncidents is the most incidents of a call.
	MaxIncidents = 10
	// MaxImpacts is the most impacts of an incident.
	MaxImpacts = 10
)

// deviceIdentifier is the format of the ID and of the name of a device: letters, digits, and the characters . _ : - /.
var deviceIdentifier = regexp.MustCompile(`^[A-Za-z0-9._:/-]+$`)

// The errors of an incident that the validation refuses.
var (
	// errNodeGroup is the error of a node group, as the scope of an impact or of a step: the reply is Unimplemented.
	errNodeGroup = errors.New("node groups are not implemented yet: report the nodes of the group in their own calls")

	// errNoImpact is the error of an incident with no impact.
	errNoImpact = errors.New("the incident has no impact: name each entity of the incident in an impact")

	// errNoAction is the error of a CRITICAL or WARNING incident with no step that has an action.
	errNoAction = errors.New("a CRITICAL or WARNING incident needs a remediation step with an action: report an " +
		"incident that needs no remediation as INFO, or turn the remediation off in the policy")

	// errInfoOnly is the error of an incident that is not INFO, from a caller whose Role allows only INFO incidents.
	errInfoOnly = fmt.Errorf("the Role of the caller allows only INFO incidents, with the verb report on "+
		"incidents/%s: an incident of another status needs incidents/%s or incidents/%s",
		grpcauth.SubresourceSelfInfo, grpcauth.SubresourceSelfAll, grpcauth.SubresourceAnyAll)
)

// NewInterceptor returns the interceptor that checks each incident of a call.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: ApplyEventDefaultsAndValidate
func NewInterceptor() grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		call, _ := req.(*incidentv1.Incidents)

		caller := grpcauth.CallerFromContext(ctx)
		if err := checkCall(caller, call.GetIncidents()); err != nil {
			refusals.WithLabelValues(status.Code(err).String()).Inc()
			klog.FromContext(ctx).V(2).Info("Refused an invalid call", "node", caller.Node, "err", err)

			return nil, err
		}

		return handler(ctx, req)
	}
}

// CheckOverridden checks a call after the override rules of the incident service with each check but the Role check.
func CheckOverridden(node, agent string, incidents []*incidentv1.Incident) error {
	return checkCall(&grpcauth.Caller{Node: node, Agent: agent}, incidents)
}

// checkCall checks the size of a call, then each incident, also INFO and dry runs, and returns the first refusal.
func checkCall(caller *grpcauth.Caller, incidents []*incidentv1.Incident) error {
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
			case errors.Is(err, errNodeGroup):
				code = codes.Unimplemented
			case errors.Is(err, errInfoOnly):
				code = codes.PermissionDenied
			}

			return status.Errorf(code, "incident %q: %v", incident.GetReason(), err)
		}

		checked = append(checked, incident)
	}

	return nil
}

// checkSize refuses with InvalidArgument a call with more than MaxIncidents incidents, or more than MaxImpacts impacts.
func checkSize(incidents []*incidentv1.Incident) error {
	if len(incidents) > MaxIncidents {
		return status.Errorf(codes.InvalidArgument, "the call has %d incidents, and a call can have at most %d: "+
			"send the other incidents in more calls", len(incidents), MaxIncidents)
	}

	for _, incident := range incidents {
		if impacts := len(incident.GetImpact()); impacts > MaxImpacts {
			return status.Errorf(codes.InvalidArgument, "incident %q: the incident has %d impacts, and an incident "+
				"can have at most %d: report the other entities in more calls", incident.GetReason(), impacts, MaxImpacts)
		}
	}

	return nil
}

// checkStatus returns errInfoOnly for an incident that is not INFO, when the subresource of the call is self-info.
func checkStatus(subresource grpcauth.Subresource, incident *incidentv1.Incident) error {
	if subresource == grpcauth.SubresourceSelfInfo && incident.GetStatus() != incidentv1.IncidentStatus_INFO {
		return errInfoOnly
	}

	return nil
}

// checkIncident checks one incident: no node group, its report, a step with an action, and each of its impacts.
func checkIncident(node, agent string, incident *incidentv1.Incident) error {
	if slices.ContainsFunc(incident.GetImpact(), func(impact *incidentv1.Impact) bool {
		return impact.GetScope() == incidentv1.ScopeType_NODE_GROUP
	}) || slices.ContainsFunc(incident.GetRemediationLadder(), func(step *incidentv1.RemediationStep) bool {
		return step.GetScope() == incidentv1.ScopeType_NODE_GROUP
	}) {
		return errNodeGroup
	}

	if _, err := convert.IncidentReport(node, agent, incident); err != nil {
		return fmt.Errorf("failed to check the IncidentReport of the incident: %w", err)
	}

	if err := checkLadder(incident); err != nil {
		return fmt.Errorf("failed to check the remediation ladder: %w", err)
	}

	if len(incident.GetImpact()) == 0 {
		return errNoImpact
	}

	for _, impact := range incident.GetImpact() {
		if err := checkImpact(node, impact); err != nil {
			return fmt.Errorf("failed to check the impact %s %s: %w", impact.GetComponentKind(), convert.Identifier(impact),
				err)
		}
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

	if slices.ContainsFunc(incident.GetRemediationLadder(), func(step *incidentv1.RemediationStep) bool {
		return step.GetSuggestedAction() != ""
	}) {
		return nil
	}

	return errNoAction
}

// checkImpact checks an impact that the report check accepted: a device by its ID or name, or the node of the call.
func checkImpact(node string, impact *incidentv1.Impact) error {
	kind, id := impact.GetComponentKind(), convert.Identifier(impact)

	switch {
	case impact.GetLabel() != "":
		return errors.New("a label names a group of nodes: name a device by its ID or its name, and the node by " +
			"its name")
	case impact.GetScope() != incidentv1.ScopeType_NODE:
		return checkDevice(kind, id)
	case kind != incidentv1.ComponentKindNode:
		return fmt.Errorf("an impact with the scope NODE has the component kind %s, not %q",
			incidentv1.ComponentKindNode, kind)
	case id != node:
		return fmt.Errorf("an impact with the scope NODE names the node %q of the call, not %q", node, id)
	default:
		return nil
	}
}

// checkDevice checks the kind and the ID or the name of the device of an impact with the scope DEVICE.
func checkDevice(kind, id string) error {
	switch {
	case kind == incidentv1.ComponentKindNode:
		return fmt.Errorf("an impact with the scope DEVICE has a device kind, not %s: give the node the scope NODE",
			incidentv1.ComponentKindNode)
	case id == "":
		return fmt.Errorf("the impact of the %s names no device: set its ID or its name", kind)
	case !deviceIdentifier.MatchString(id):
		return fmt.Errorf("the ID or the name of the %s has a character that is not a letter, a digit, or one of "+
			". _ : - /", kind)
	case strings.Contains(id, ".."):
		return fmt.Errorf("the ID or the name of the %s has \"..\", which a path reads as the parent folder", kind)
	default:
		return nil
	}
}

// checkRepeats refuses an incident after the earlier ones of its call: a status of a reason twice, or an entity twice.
func checkRepeats(node string, earlier []*incidentv1.Incident, incident *incidentv1.Incident) error {
	reason, state, entities := incident.GetReason(), incident.GetStatus(), entitiesOf(node, incident)

	var seen []v1alpha1.EntitySelector

	for _, entity := range entities {
		if slices.Contains(seen, entity) {
			return fmt.Errorf("the reason %s names %s %s twice: name each entity once for a reason", reason,
				entity.Kind, entity.Match)
		}

		seen = append(seen, entity)
	}

	for _, other := range earlier {
		if other.GetReason() != reason {
			continue
		}

		if other.GetStatus() == state {
			return fmt.Errorf("the reason %s has a second incident with the status %s: send one incident for each "+
				"status of a reason", reason, state)
		}

		for _, entity := range entities {
			if slices.Contains(entitiesOf(node, other), entity) {
				return fmt.Errorf("the reason %s names %s %s twice: an entity has one status for a reason", reason,
					entity.Kind, entity.Match)
			}
		}
	}

	return nil
}

// entitiesOf returns the entity of each impact of an incident, in order.
func entitiesOf(node string, incident *incidentv1.Incident) []v1alpha1.EntitySelector {
	entities := make([]v1alpha1.EntitySelector, 0, len(incident.GetImpact()))

	for _, impact := range incident.GetImpact() {
		entities = append(entities, convert.Entity(node, impact))
	}

	return entities
}
