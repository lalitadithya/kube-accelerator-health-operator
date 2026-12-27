package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// managerPrefix starts the field manager of the impacts of an agent on one entity in one entry type.
const managerPrefix = "agent-"

// errLostRace means that another write changed the Incident after the read: the caller sends the call again.
var errLostRace = errors.New("another write changed the Incident")

// entryTypes are the entries of the empty Incident, in order: the API server writes no node group.
var entryTypes = []incidentv1alpha1.IncidentType{
	incidentv1alpha1.IncidentTypeDeviceFailed,
	incidentv1alpha1.IncidentTypeDeviceDegraded,
	incidentv1alpha1.IncidentTypeNodeFailed,
	incidentv1alpha1.IncidentTypeNodeDegraded,
}

// processIncidents writes a call that changes impacts: the merge into the live Incident, the write checks, the applies.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: PlatformConnectorServer.handle
func (s *IncidentService) processIncidents(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
) error {
	opened, resolved := s.impactsOf(ctx, nodeName, agent, incidents)
	if !changesImpacts(opened, resolved) {
		incidentWrites.WithLabelValues(writeUnchanged).Inc()

		return nil
	}

	liveIncident := &incidentv1alpha1.Incident{}
	err := s.client.Get(ctx, client.ObjectKey{Name: nodeName}, liveIncident)

	switch {
	case apierrors.IsNotFound(err) && !opensImpacts(opened):
		incidentWrites.WithLabelValues(writeUnchanged).Inc()

		return nil
	case apierrors.IsNotFound(err):
		liveIncident = s.emptyIncident(nodeName)
	case err != nil:
		return fmt.Errorf("failed to read the Incident: %w", err)
	}

	original := liveIncident.DeepCopy()
	open := s.openReasons(opened)

	for i, live := range liveIncident.Spec.Incidents {
		entry := s.resolveImpacts(agent, original, live, open, resolved)

		merged := s.addImpacts(entry, opened[live.Type])
		if !s.shouldSkipEntry(ctx, merged, opened[live.Type]) {
			entry = merged
		}

		liveIncident.Spec.Incidents[i] = entry
	}

	if err := s.writeChanges(ctx, agent, original, liveIncident, incidents); err != nil {
		return fmt.Errorf("failed to write the changes of the call: %w", err)
	}

	return nil
}

// impactsOf returns the impacts that a call opens, by entry type and field manager, and resolves, by reason.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: PlatformConnectorServer.handle
func (s *IncidentService) impactsOf(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
) (map[incidentv1alpha1.IncidentType]map[string][]incidentv1alpha1.Impact, map[string][]incidentv1alpha1.Impact) {
	resolved := map[string][]incidentv1alpha1.Impact{}
	opened := map[incidentv1alpha1.IncidentType]map[string][]incidentv1alpha1.Impact{
		incidentv1alpha1.IncidentTypeDeviceFailed:   {},
		incidentv1alpha1.IncidentTypeDeviceDegraded: {},
		incidentv1alpha1.IncidentTypeNodeFailed:     {},
		incidentv1alpha1.IncidentTypeNodeDegraded:   {},
	}

	for _, incident := range incidents {
		if s.shouldSkip(ctx, incident) {
			continue
		}

		for _, reported := range incident.GetImpact() {
			entity := convert.Entity(nodeName, reported)

			if incident.GetStatus() == incidentv1.IncidentStatus_RESOLVED {
				reason := incident.GetReason()
				resolved[reason] = append(resolved[reason], incidentv1alpha1.Impact{
					Entity:   s.deviceEntity(entity),
					Reason:   reason,
					Agent:    agent,
					Resolved: true,
				})

				continue
			}

			entryType, impact := s.impactOf(agent, incident, entity)
			manager := s.fieldManager(agent, entryType, impact.Entity)
			opened[entryType][manager] = s.put(opened[entryType][manager], impact)
		}
	}

	return opened, resolved
}

// opensImpacts reports whether a call opens an impact: with no Incident, a call that opens none changes nothing.
func opensImpacts(opened map[incidentv1alpha1.IncidentType]map[string][]incidentv1alpha1.Impact) bool {
	for _, managers := range opened {
		if len(managers) > 0 {
			return true
		}
	}

	return false
}

// changesImpacts reports whether a call opens or resolves an impact. A call of only INFO and dry runs does neither.
// NVSentinel: platform-connectors/pkg/connectors/nodehealth/connector.go: remediable
func changesImpacts(
	opened map[incidentv1alpha1.IncidentType]map[string][]incidentv1alpha1.Impact,
	resolved map[string][]incidentv1alpha1.Impact,
) bool {
	return len(resolved) > 0 || opensImpacts(opened)
}

// shouldSkip reports whether the service skips an incident, and logs the skip: an INFO, or a dry run.
func (s *IncidentService) shouldSkip(ctx context.Context, incident *incidentv1.Incident) bool {
	logger := klog.FromContext(ctx)

	switch {
	case incident.GetStatus() == incidentv1.IncidentStatus_INFO:
		logger.V(4).Info("Skipped an INFO incident", "incident", incident.GetReason())

		return true
	case incident.GetDryRun():
		logger.V(4).Info("Skipped a dry-run incident", "incident", incident.GetReason())

		return true
	default:
		return false
	}
}

// impactOf returns the entry type and the CR impact of the entity of an open incident of the agent.
func (s *IncidentService) impactOf(
	agent string,
	incident *incidentv1.Incident,
	entity incidentv1alpha1.EntitySelector,
) (incidentv1alpha1.IncidentType, incidentv1alpha1.Impact) {
	ladder := convert.RecoveryLadder(incident.GetRemediationLadder())
	entryType := s.typeOf(entity, incident.GetStatus(), ladder)

	impactEntity := ""
	if s.deviceEntry(entryType) {
		impactEntity = incidentv1alpha1.EntityOf(entity)
	}

	return entryType, incidentv1alpha1.Impact{
		Entity:          impactEntity,
		Reason:          incident.GetReason(),
		Agent:           agent,
		RecoveryLadder:  ladder,
		ValidationTests: slices.Clone(incident.GetValidationTests()),
	}
}

// typeOf returns the type of the entry of an entity: a device whose first step acts on the device is a device entry.
func (s *IncidentService) typeOf(
	entity incidentv1alpha1.EntitySelector,
	status incidentv1.IncidentStatus,
	ladder []incidentv1alpha1.RecoveryStep,
) incidentv1alpha1.IncidentType {
	firstStepOnDevice := len(ladder) == 0 || ladder[0].Scope == incidentv1alpha1.ScopeDevice
	device := entity.Kind != incidentv1alpha1.EntityKindNode && firstStepOnDevice
	degraded := status == incidentv1.IncidentStatus_WARNING

	switch {
	case device && degraded:
		return incidentv1alpha1.IncidentTypeDeviceDegraded
	case device:
		return incidentv1alpha1.IncidentTypeDeviceFailed
	case degraded:
		return incidentv1alpha1.IncidentTypeNodeDegraded
	default:
		return incidentv1alpha1.IncidentTypeNodeFailed
	}
}

// deviceEntity returns the entity of a device as kind/match, or empty for the node.
func (s *IncidentService) deviceEntity(entity incidentv1alpha1.EntitySelector) string {
	if entity.Kind == incidentv1alpha1.EntityKindNode {
		return ""
	}

	return incidentv1alpha1.EntityOf(entity)
}

// fieldManager returns the field manager of the impacts of the agent on the entity in the entry type: a short hash.
func (s *IncidentService) fieldManager(agent string, entryType incidentv1alpha1.IncidentType, entity string) string {
	sum := sha256.Sum256([]byte(agent + "/" + string(entryType) + "/" + entity))

	return managerPrefix + hex.EncodeToString(sum[:])[:16]
}

// put returns the impacts with the open impact of its key: in the old place with its count, plus one after an end.
func (s *IncidentService) put(
	impacts []incidentv1alpha1.Impact,
	impact incidentv1alpha1.Impact,
) []incidentv1alpha1.Impact {
	for i, stored := range impacts {
		sameKey := stored.Entity == impact.Entity && stored.Reason == impact.Reason && stored.Agent == impact.Agent
		if !sameKey {
			continue
		}

		impact.ReopenCount = stored.ReopenCount
		if stored.Resolved {
			impact.ReopenCount++
		}

		impacts[i] = impact

		return impacts
	}

	return append(impacts, impact)
}

// openReasons returns the reasons of the impacts that the call opens: the reasons in the maps of the types.
func (s *IncidentService) openReasons(
	opened map[incidentv1alpha1.IncidentType]map[string][]incidentv1alpha1.Impact,
) []string {
	var open []string

	for _, managers := range opened {
		for _, impacts := range managers {
			for _, impact := range impacts {
				if !slices.Contains(open, impact.Reason) {
					open = append(open, impact.Reason)
				}
			}
		}
	}

	return open
}

// resolveImpacts returns the live entry with each open impact of the agent that the resolved map resolves.
func (s *IncidentService) resolveImpacts(
	agent string,
	original *incidentv1alpha1.Incident,
	live incidentv1alpha1.IncidentEntry,
	open []string,
	resolved map[string][]incidentv1alpha1.Impact,
) incidentv1alpha1.IncidentEntry {
	entry := *live.DeepCopy()

	for j, impact := range entry.Impact {
		openOfAgent := impact.Agent == agent && !impact.Resolved
		if openOfAgent && s.resolves(original, live.Type, impact, open, resolved) {
			entry.Impact[j].Resolved = true
		}
	}

	return entry
}

// resolves reports whether a RESOLVED ends an impact: by entity, or by reason in a node entry if no device has it open.
func (s *IncidentService) resolves(
	original *incidentv1alpha1.Incident,
	entryType incidentv1alpha1.IncidentType,
	impact incidentv1alpha1.Impact,
	open []string,
	resolved map[string][]incidentv1alpha1.Impact,
) bool {
	if s.deviceEntry(entryType) {
		for _, end := range resolved[impact.Reason] {
			if end.Entity == impact.Entity {
				return true
			}
		}

		return false
	}

	if slices.Contains(open, impact.Reason) {
		return false
	}

	for _, end := range resolved[impact.Reason] {
		if !s.openIn(original, end, deviceTypes...) {
			return true
		}
	}

	return false
}

// addImpacts returns the entry with each impact that the call provides, by its key: in the old place, or at the end.
func (s *IncidentService) addImpacts(
	entry incidentv1alpha1.IncidentEntry,
	provided map[string][]incidentv1alpha1.Impact,
) incidentv1alpha1.IncidentEntry {
	merged := *entry.DeepCopy()

	for _, manager := range slices.Sorted(maps.Keys(provided)) {
		for _, impact := range provided[manager] {
			merged.Impact = s.put(merged.Impact, impact)
		}
	}

	return merged
}

// shouldSkipEntry reports whether the entry drops the impacts of the call, and logs it: no rule selects the entry.
func (s *IncidentService) shouldSkipEntry(
	ctx context.Context,
	merged incidentv1alpha1.IncidentEntry,
	provided map[string][]incidentv1alpha1.Impact,
) bool {
	logger := klog.FromContext(ctx)

	if len(provided) == 0 || s.policies == nil {
		return false
	}

	policies, err := pipelinepolicy.MatchingPolicies(ctx, s.policies, &merged)
	if err != nil {
		logger.Error(err, "A rule of the PipelinePolicies failed to evaluate: the entry keeps the impacts of the call",
			"entryType", merged.Type)

		return false
	}

	if len(policies) > 0 || len(s.aggregate[merged.Type]) > 0 {
		return false
	}

	logger.V(2).Info("Dropped the impacts of the call: no rule selects the entry",
		"entryType", merged.Type)

	return true
}

// checkWrite refuses the merged Incident: deleted, a changed ladder, a RESOLVED for an impact with tests, or the cap.
func (s *IncidentService) checkWrite(original, merged *incidentv1alpha1.Incident) error {
	if original.DeletionTimestamp != nil {
		return ErrDeleted
	}

	for _, entry := range merged.Spec.Incidents {
		for _, impact := range entry.Impact {
			if s.ladderChanged(original, entry.Type, impact) {
				entity, _ := incidentv1alpha1.ImpactEntity(&entry, &impact)

				return fmt.Errorf(
					"%w: the Incident has the impact %q of %s %s with another ladder",
					ErrLadderChanged,
					impact.Reason,
					entity.Kind,
					entity.Match,
				)
			}

			resolvedWithTests := len(impact.ValidationTests) > 0 && impact.Resolved
			if resolvedWithTests && s.openIn(original, impact, entry.Type) {
				return fmt.Errorf(
					"%w: a RESOLVED report for the impact %q of %q, which has validation tests",
					ErrRefused,
					impact.Reason,
					impact.Entity,
				)
			}
		}
	}

	errs := incidentvalidation.ValidateIncidentSpec(
		&merged.Spec,
		&original.Spec,
		incidentvalidation.APIServer,
		s.incidentController,
	)
	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", ErrRefused, errs.ToAggregate())
	}

	return nil
}

// openIn reports whether an entry of the types of the Incident has the impact open: its entity, reason and agent.
func (s *IncidentService) openIn(
	incident *incidentv1alpha1.Incident,
	impact incidentv1alpha1.Impact,
	ofTypes ...incidentv1alpha1.IncidentType,
) bool {
	for _, entry := range incident.Spec.Incidents {
		if !slices.Contains(ofTypes, entry.Type) {
			continue
		}

		for _, stored := range entry.Impact {
			sameKey := stored.Entity == impact.Entity && stored.Reason == impact.Reason && stored.Agent == impact.Agent
			if sameKey && !stored.Resolved {
				return true
			}
		}
	}

	return false
}

// ladderChanged reports whether the entry of the type of the Incident has the impact, open or not, with another ladder.
func (s *IncidentService) ladderChanged(
	incident *incidentv1alpha1.Incident,
	entryType incidentv1alpha1.IncidentType,
	impact incidentv1alpha1.Impact,
) bool {
	for _, entry := range incident.Spec.Incidents {
		if entry.Type != entryType {
			continue
		}

		for _, stored := range entry.Impact {
			sameKey := stored.Entity == impact.Entity && stored.Reason == impact.Reason && stored.Agent == impact.Agent
			if sameKey && !slices.Equal(stored.RecoveryLadder, impact.RecoveryLadder) {
				return true
			}
		}
	}

	return false
}

// writeChanges checks the merged Incident, and then writes each manager whose impacts the merge changed.
func (s *IncidentService) writeChanges(
	ctx context.Context,
	agent string,
	original *incidentv1alpha1.Incident,
	merged *incidentv1alpha1.Incident,
	incidents []*incidentv1.Incident,
) error {
	if err := s.checkWrite(original, merged); err != nil {
		return fmt.Errorf("failed to check the merged Incident: %w", err)
	}

	applies := s.changedManagers(agent, original, merged)
	if len(applies) == 0 {
		incidentWrites.WithLabelValues(writeUnchanged).Inc()

		return nil
	}

	created := original.ResourceVersion == ""
	target := merged.DeepCopy()

	if created {
		empty, err := s.createIncident(ctx, merged.Name)
		if err != nil {
			return fmt.Errorf("failed to create the Incident: %w", err)
		}

		target = empty
	} else if err := s.checkNode(ctx, merged); err != nil {
		return fmt.Errorf("failed to check the Node of the Incident: %w", err)
	}

	ctx, span := s.startWrite(ctx, target, created)
	err := s.applyManagers(ctx, target, agent, applies)
	s.endWrite(span, target, err)

	if err != nil {
		return fmt.Errorf("failed to apply the changes: %w", err)
	}

	result := writeUpdated
	if created {
		result = writeCreated
	}

	incidentWrites.WithLabelValues(result).Inc()

	changed := s.changedImpacts(original, merged, agent, incidents)
	grpcratelimit.ReservationsFromContext(ctx).Commit(changed...)
	impactChanges.Add(float64(len(changed)))

	logger := klog.FromContext(ctx)
	logger.V(2).Info("Applied the call to the Incident", "applies", len(applies))

	return nil
}

// changedManagers returns an entry with all the impacts of each manager whose impacts the merge changed, in order.
func (s *IncidentService) changedManagers(
	agent string,
	original *incidentv1alpha1.Incident,
	merged *incidentv1alpha1.Incident,
) []incidentv1alpha1.IncidentEntry {
	var applies []incidentv1alpha1.IncidentEntry

	for _, entry := range merged.Spec.Incidents {
		var entities []string

		for _, impact := range entry.Impact {
			if impact.Agent == agent && !slices.Contains(entities, impact.Entity) {
				entities = append(entities, impact.Entity)
			}
		}

		for _, entity := range entities {
			impacts := s.impactsOn(merged, agent, entry.Type, entity)
			if !s.sameImpacts(s.impactsOn(original, agent, entry.Type, entity), impacts) {
				applies = append(applies, incidentv1alpha1.IncidentEntry{Type: entry.Type, Impact: impacts})
			}
		}
	}

	return applies
}

// impactsOn returns the impacts of the agent on the entity in the entry of the type of the Incident.
func (s *IncidentService) impactsOn(
	incident *incidentv1alpha1.Incident,
	agent string,
	entryType incidentv1alpha1.IncidentType,
	entity string,
) []incidentv1alpha1.Impact {
	var impacts []incidentv1alpha1.Impact

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if entry.Type == entryType && impact.Entity == entity && impact.Agent == agent {
				impacts = append(impacts, impact)
			}
		}
	}

	return impacts
}

// sameImpacts reports whether two lists have the same impacts, one for each reason, in any order.
func (s *IncidentService) sameImpacts(live, desired []incidentv1alpha1.Impact) bool {
	if len(live) != len(desired) {
		return false
	}

	for _, impact := range desired {
		matched := false

		for _, stored := range live {
			if stored.Reason == impact.Reason {
				matched = apiequality.Semantic.DeepEqual(stored, impact)

				break
			}
		}

		if !matched {
			return false
		}
	}

	return true
}

// createIncident creates the empty Incident of the node, which its Node owns, with the UID of the Node, and returns it.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.write
func (s *IncidentService) createIncident(ctx context.Context, nodeName string) (*incidentv1alpha1.Incident, error) {
	uid, err := s.nodeUID(ctx, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to get the UID of the Node: %w", err)
	}

	created := s.emptyIncident(nodeName)
	created.Spec.NodeMeta.UID = uid
	created.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "Node",
			Name:       nodeName,
			UID:        uid,
		},
	}

	errs := incidentvalidation.ValidateIncidentSpec(&created.Spec, nil, incidentvalidation.APIServer, s.incidentController)
	if len(errs) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrRefused, errs.ToAggregate())
	}

	err = s.client.Create(ctx, created)
	if apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("failed to send the create: %w: %w", errLostRace, err)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to send the create: %w", err)
	}

	logger := klog.FromContext(ctx)
	logger.V(2).Info("Created the empty Incident", "incident", created.Name)

	return created, nil
}

// checkNode returns ErrEarlierNode when the Node of the Incident has another UID, or ErrRefused with no nodeMeta.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.checkNode
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: ownerError
func (s *IncidentService) checkNode(ctx context.Context, incident *incidentv1alpha1.Incident) error {
	if incident.Spec.NodeMeta == nil {
		return fmt.Errorf("%w: the Incident has no nodeMeta", ErrRefused)
	}

	uid, err := s.nodeUID(ctx, incident.Name)
	if err != nil {
		return fmt.Errorf("failed to get the UID of the Node: %w", err)
	}

	if incident.Spec.NodeMeta.UID != uid {
		return fmt.Errorf(
			"the Incident has the UID %s, and the Node has the UID %s: %w",
			incident.Spec.NodeMeta.UID,
			uid,
			ErrEarlierNode,
		)
	}

	return nil
}

// nodeUID returns the UID of the Node from the metadata that nodes reads, or ErrNoNode when nodes has no such Node.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.nodeUID
func (s *IncidentService) nodeUID(ctx context.Context, nodeName string) (types.UID, error) {
	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	err := s.nodes.Get(ctx, client.ObjectKey{Name: nodeName}, metadata)
	if apierrors.IsNotFound(err) {
		return "", ErrNoNode
	}

	if err != nil {
		return "", fmt.Errorf("failed to read the Node: %w", err)
	}

	return metadata.UID, nil
}

// applyManagers applies each changed manager with force and the resourceVersion: of the read, then of each reply.
func (s *IncidentService) applyManagers(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	agent string,
	applies []incidentv1alpha1.IncidentEntry,
) error {
	for _, entry := range applies {
		manager := s.fieldManager(agent, entry.Type, entry.Impact[0].Entity)
		spec := &incidentv1alpha1.IncidentSpec{Incidents: []incidentv1alpha1.IncidentEntry{entry}}

		reply, err := kubeclient.ApplySpec(ctx, s.client, incident, spec, manager, true)
		if apierrors.IsConflict(err) {
			return fmt.Errorf("failed to send the apply of the field manager %s: %w: %w", manager, errLostRace, err)
		}

		if err != nil {
			return fmt.Errorf("failed to send the apply of the field manager %s: %w", manager, err)
		}

		incident.ResourceVersion = reply.GetResourceVersion()
		incident.Generation = reply.GetGeneration()
	}

	return nil
}

// emptyIncident returns the empty Incident of the node in memory: its nodeMeta with no UID, and four empty entries.
func (s *IncidentService) emptyIncident(nodeName string) *incidentv1alpha1.Incident {
	incident := &incidentv1alpha1.Incident{
		Spec: incidentv1alpha1.IncidentSpec{
			NodeMeta: &incidentv1alpha1.NodeMeta{Name: nodeName},
		},
	}
	incident.Name = nodeName

	for _, entryType := range entryTypes {
		entry := incidentv1alpha1.IncidentEntry{Type: entryType}
		if !s.deviceEntry(entryType) {
			entry.Selector = &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName}
		}

		incident.Spec.Incidents = append(incident.Spec.Incidents, entry)
	}

	return incident
}

// deviceEntry reports whether an entry of the type is a device entry, whose impacts name their devices.
func (s *IncidentService) deviceEntry(entryType incidentv1alpha1.IncidentType) bool {
	return entryType == incidentv1alpha1.IncidentTypeDeviceFailed ||
		entryType == incidentv1alpha1.IncidentTypeDeviceDegraded
}
