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
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// managerPrefix starts the field manager of the impacts of an agent on one entity in one entry type.
const managerPrefix = "agent-"

// errLostRace means that another write changed the Incident after the read: the caller sends the call again.
var errLostRace = errors.New("another write changed the Incident: send the call again")

// entryTypes are the entries of the empty Incident, in order: the API server writes no node group.
var entryTypes = []v1alpha1.IncidentType{v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded,
	v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded}

// processIncidents writes a valid call: the maps, the merge into the live Incident, the write checks and the applies.
// NVSentinel: platform-connectors/pkg/server/platform_connector_server.go: PlatformConnectorServer.handle
func (s *IncidentService) processIncidents(ctx context.Context, node, agent string,
	incidents []*incidentv1.Incident) error {
	resolved := map[string][]v1alpha1.Impact{}
	opened := map[v1alpha1.IncidentType]map[string][]v1alpha1.Impact{
		v1alpha1.IncidentTypeDeviceFailed:   {},
		v1alpha1.IncidentTypeDeviceDegraded: {},
		v1alpha1.IncidentTypeNodeFailed:     {},
		v1alpha1.IncidentTypeNodeDegraded:   {},
	}

	for _, incident := range incidents {
		if s.shouldSkip(ctx, incident) {
			continue
		}

		for _, reported := range incident.GetImpact() {
			entity := convert.Entity(node, reported)

			if incident.GetStatus() == incidentv1.IncidentStatus_RESOLVED {
				reason := incident.GetReason()
				resolved[reason] = append(resolved[reason], v1alpha1.Impact{Entity: s.deviceEntity(entity),
					Reason: reason, Agent: agent, Resolved: true})

				continue
			}

			entryType, impact := s.impactOf(agent, incident, entity)
			manager := s.fieldManager(agent, entryType, impact.Entity)
			opened[entryType][manager] = s.put(opened[entryType][manager], impact)
		}
	}

	liveIncident := &v1alpha1.Incident{}
	err := s.client.Get(ctx, client.ObjectKey{Name: node}, liveIncident)

	switch {
	case apierrors.IsNotFound(err):
		liveIncident = s.emptyIncident(node)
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

// shouldSkip reports whether the service skips an incident, and logs the skip: an INFO, or a dry run.
func (s *IncidentService) shouldSkip(ctx context.Context, incident *incidentv1.Incident) bool {
	switch {
	case incident.GetStatus() == incidentv1.IncidentStatus_INFO:
		klog.FromContext(ctx).V(2).Info("Skipped an INFO incident", "incident", incident.GetReason())

		return true
	case incident.GetDryRun():
		klog.FromContext(ctx).V(2).Info("Skipped a dry-run incident", "incident", incident.GetReason())

		return true
	default:
		return false
	}
}

// impactOf returns the entry type and the CR impact of the entity of an open incident of the agent.
func (s *IncidentService) impactOf(agent string, incident *incidentv1.Incident,
	entity v1alpha1.EntitySelector) (v1alpha1.IncidentType, v1alpha1.Impact) {
	ladder := convert.RecoveryLadder(incident.GetRemediationLadder())
	entryType := s.typeOf(entity, incident.GetStatus(), ladder)

	impactEntity := ""
	if s.deviceEntry(entryType) {
		impactEntity = v1alpha1.EntityOf(entity)
	}

	return entryType, v1alpha1.Impact{Entity: impactEntity, Reason: incident.GetReason(), Agent: agent,
		RecoveryLadder: ladder, ValidationTests: slices.Clone(incident.GetValidationTests())}
}

// typeOf returns the type of the entry of an entity: a device whose first step acts on the device is a device failure.
func (s *IncidentService) typeOf(entity v1alpha1.EntitySelector, status incidentv1.IncidentStatus,
	ladder []v1alpha1.RecoveryStep) v1alpha1.IncidentType {
	device := entity.Kind != v1alpha1.EntityKindNode && (len(ladder) == 0 || ladder[0].Scope == v1alpha1.ScopeDevice)
	degraded := status == incidentv1.IncidentStatus_WARNING

	switch {
	case device && degraded:
		return v1alpha1.IncidentTypeDeviceDegraded
	case device:
		return v1alpha1.IncidentTypeDeviceFailed
	case degraded:
		return v1alpha1.IncidentTypeNodeDegraded
	default:
		return v1alpha1.IncidentTypeNodeFailed
	}
}

// deviceEntity returns the entity of a device as kind/match, or empty for the node.
func (s *IncidentService) deviceEntity(entity v1alpha1.EntitySelector) string {
	if entity.Kind == v1alpha1.EntityKindNode {
		return ""
	}

	return v1alpha1.EntityOf(entity)
}

// fieldManager returns the field manager of the impacts of the agent on the entity in the entry type: a short hash.
func (s *IncidentService) fieldManager(agent string, entryType v1alpha1.IncidentType, entity string) string {
	sum := sha256.Sum256([]byte(agent + "/" + string(entryType) + "/" + entity))

	return managerPrefix + hex.EncodeToString(sum[:])[:16]
}

// put returns the impacts with the impact of its key (entity, reason, agent): in the old place, or at the end.
func (s *IncidentService) put(impacts []v1alpha1.Impact, impact v1alpha1.Impact) []v1alpha1.Impact {
	if i := slices.IndexFunc(impacts, func(old v1alpha1.Impact) bool {
		return old.Entity == impact.Entity && old.Reason == impact.Reason && old.Agent == impact.Agent
	}); i >= 0 {
		impacts[i] = impact

		return impacts
	}

	return append(impacts, impact)
}

// openReasons returns the reasons of the impacts that the call opens: the reasons in the maps of the types.
func (s *IncidentService) openReasons(opened map[v1alpha1.IncidentType]map[string][]v1alpha1.Impact) []string {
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
func (s *IncidentService) resolveImpacts(agent string, original *v1alpha1.Incident, live v1alpha1.IncidentEntry,
	open []string, resolved map[string][]v1alpha1.Impact) v1alpha1.IncidentEntry {
	entry := *live.DeepCopy()

	for j, impact := range entry.Impact {
		if impact.Agent == agent && !impact.Resolved && s.resolves(original, live.Type, impact, open, resolved) {
			entry.Impact[j].Resolved = true
		}
	}

	return entry
}

// resolves reports whether a RESOLVED ends an impact: by entity, or by reason in a node entry if no device has it open.
func (s *IncidentService) resolves(original *v1alpha1.Incident, entryType v1alpha1.IncidentType,
	impact v1alpha1.Impact, open []string, resolved map[string][]v1alpha1.Impact) bool {
	if s.deviceEntry(entryType) {
		return slices.ContainsFunc(resolved[impact.Reason], func(end v1alpha1.Impact) bool {
			return end.Entity == impact.Entity
		})
	}

	return !slices.Contains(open, impact.Reason) && slices.ContainsFunc(resolved[impact.Reason],
		func(end v1alpha1.Impact) bool { return !s.openIn(original, end, deviceTypes...) })
}

// addImpacts returns the entry with each impact that the call provides, by its key: in the old place, or at the end.
func (s *IncidentService) addImpacts(entry v1alpha1.IncidentEntry,
	provided map[string][]v1alpha1.Impact) v1alpha1.IncidentEntry {
	merged := *entry.DeepCopy()

	for _, manager := range slices.Sorted(maps.Keys(provided)) {
		for _, impact := range provided[manager] {
			merged.Impact = s.put(merged.Impact, impact)
		}
	}

	return merged
}

// shouldSkipEntry reports whether the entry drops the impacts of the call, and logs it: no rule selects the entry.
func (s *IncidentService) shouldSkipEntry(ctx context.Context, merged v1alpha1.IncidentEntry,
	provided map[string][]v1alpha1.Impact) bool {
	if len(provided) == 0 || s.policies == nil {
		return false
	}

	policies, err := pipelinepolicy.MatchingPolicies(ctx, s.policies, &merged)
	if err != nil {
		klog.FromContext(ctx).Error(err, "A rule of the PipelinePolicies failed to evaluate: the failure keeps the "+
			"impacts of the call", "failure", merged.Type)

		return false
	}

	if len(policies) > 0 || len(s.aggregate[merged.Type]) > 0 {
		return false
	}

	klog.FromContext(ctx).V(2).Info("Dropped the impacts of the call: no rule selects the failure", "failure",
		merged.Type)

	return true
}

// checkWrite refuses the merged Incident: deleted, a changed ladder, a RESOLVED for an impact with tests, or the cap.
func (s *IncidentService) checkWrite(original, merged *v1alpha1.Incident) error {
	if original.DeletionTimestamp != nil {
		return ErrDeleted
	}

	for _, entry := range merged.Spec.Incidents {
		for _, impact := range entry.Impact {
			if s.ladderChanged(original, entry.Type, impact) {
				entity, _ := v1alpha1.ImpactEntity(&entry, &impact)

				return fmt.Errorf("%w: the Incident has the impact %q of %s %s with another ladder", ErrLadderChanged,
					impact.Reason, entity.Kind, entity.Match)
			}

			if len(impact.ValidationTests) > 0 && impact.Resolved && s.openIn(original, impact, entry.Type) {
				return fmt.Errorf("%w: the impact %q of %q has validation tests, so their pass resolves it, not a "+
					"RESOLVED report", ErrRefused, impact.Reason, impact.Entity)
			}
		}
	}

	if errs := validation.ValidateIncidentSpec(&merged.Spec, &original.Spec, validation.APIServer,
		s.incidentController); len(errs) > 0 {
		return fmt.Errorf("%w: %w", ErrRefused, errs.ToAggregate())
	}

	return nil
}

// openIn reports whether an entry of the types of the Incident has the impact open: its entity, reason and agent.
func (s *IncidentService) openIn(incident *v1alpha1.Incident, impact v1alpha1.Impact,
	ofTypes ...v1alpha1.IncidentType) bool {
	return slices.ContainsFunc(incident.Spec.Incidents, func(entry v1alpha1.IncidentEntry) bool {
		return slices.Contains(ofTypes, entry.Type) && slices.ContainsFunc(entry.Impact, func(old v1alpha1.Impact) bool {
			return old.Entity == impact.Entity && old.Reason == impact.Reason && old.Agent == impact.Agent &&
				!old.Resolved
		})
	})
}

// ladderChanged reports whether the entry of the type of the Incident has the impact, open or not, with another ladder.
func (s *IncidentService) ladderChanged(incident *v1alpha1.Incident, entryType v1alpha1.IncidentType,
	impact v1alpha1.Impact) bool {
	return slices.ContainsFunc(incident.Spec.Incidents, func(entry v1alpha1.IncidentEntry) bool {
		return entry.Type == entryType && slices.ContainsFunc(entry.Impact, func(old v1alpha1.Impact) bool {
			return old.Entity == impact.Entity && old.Reason == impact.Reason && old.Agent == impact.Agent &&
				!slices.Equal(old.RecoveryLadder, impact.RecoveryLadder)
		})
	})
}

// writeChanges checks the merged Incident, and then writes each manager whose impacts the merge changed.
func (s *IncidentService) writeChanges(ctx context.Context, agent string, original, merged *v1alpha1.Incident,
	incidents []*incidentv1.Incident) error {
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
	klog.FromContext(ctx).V(2).Info("Applied the call to the Incident", "applies", len(applies))

	return nil
}

// changedManagers returns an entry with all the impacts of each manager whose impacts the merge changed, in order.
func (s *IncidentService) changedManagers(agent string, original, merged *v1alpha1.Incident) []v1alpha1.IncidentEntry {
	var applies []v1alpha1.IncidentEntry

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
				applies = append(applies, v1alpha1.IncidentEntry{Type: entry.Type, Impact: impacts})
			}
		}
	}

	return applies
}

// impactsOn returns the impacts of the agent on the entity in the entry of the type of the Incident.
func (s *IncidentService) impactsOn(incident *v1alpha1.Incident, agent string, entryType v1alpha1.IncidentType,
	entity string) []v1alpha1.Impact {
	var impacts []v1alpha1.Impact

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
func (s *IncidentService) sameImpacts(live, desired []v1alpha1.Impact) bool {
	return len(live) == len(desired) && !slices.ContainsFunc(desired, func(impact v1alpha1.Impact) bool {
		i := slices.IndexFunc(live, func(old v1alpha1.Impact) bool { return old.Reason == impact.Reason })

		return i < 0 || !equality.Semantic.DeepEqual(live[i], impact)
	})
}

// createIncident creates the empty Incident of the node, which its Node owns, with the UID of the Node, and returns it.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.write
func (s *IncidentService) createIncident(ctx context.Context, node string) (*v1alpha1.Incident, error) {
	uid, err := s.nodeUID(ctx, node)
	if err != nil {
		return nil, fmt.Errorf("failed to get the UID of the Node: %w", err)
	}

	created := s.emptyIncident(node)
	created.Spec.NodeMeta.UID = uid
	created.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Node", Name: node, UID: uid,
	}}

	if errs := validation.ValidateIncidentSpec(&created.Spec, nil, validation.APIServer,
		s.incidentController); len(errs) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrRefused, errs.ToAggregate())
	}

	err = s.client.Create(ctx, created)
	if apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("failed to send the create: %w: %w", errLostRace, err)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to send the create: %w", err)
	}

	klog.FromContext(ctx).V(2).Info("Created the empty Incident", "incident", created.Name)

	return created, nil
}

// checkNode returns ErrEarlierNode when the Node of the Incident has another UID, or ErrRefused with no nodeMeta.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.checkNode
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: ownerError
func (s *IncidentService) checkNode(ctx context.Context, incident *v1alpha1.Incident) error {
	if incident.Spec.NodeMeta == nil {
		return fmt.Errorf("%w: the Incident has no nodeMeta, which the API server sets at the create", ErrRefused)
	}

	uid, err := s.nodeUID(ctx, incident.Name)
	if err != nil {
		return fmt.Errorf("failed to get the UID of the Node: %w", err)
	}

	if incident.Spec.NodeMeta.UID != uid {
		return fmt.Errorf("the Incident has the UID %s, and the Node has the UID %s: %w", incident.Spec.NodeMeta.UID,
			uid, ErrEarlierNode)
	}

	return nil
}

// nodeUID returns the UID of the Node from a read of its metadata only, or ErrNoNode when the Node does not exist.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.nodeUID
func (s *IncidentService) nodeUID(ctx context.Context, node string) (types.UID, error) {
	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	err := s.nodes.Get(ctx, client.ObjectKey{Name: node}, metadata)
	if apierrors.IsNotFound(err) {
		return "", ErrNoNode
	}

	if err != nil {
		return "", fmt.Errorf("failed to read the Node: %w", err)
	}

	return metadata.UID, nil
}

// applyManagers applies each changed manager with force and the resourceVersion: of the read, then of each reply.
func (s *IncidentService) applyManagers(ctx context.Context, incident *v1alpha1.Incident, agent string,
	applies []v1alpha1.IncidentEntry) error {
	for _, entry := range applies {
		manager := s.fieldManager(agent, entry.Type, entry.Impact[0].Entity)

		reply, err := kubeclient.ApplySpec(ctx, s.client, incident,
			&v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{entry}}, manager, true)
		if apierrors.IsConflict(err) {
			return fmt.Errorf("failed to send the apply of the field manager %s: %w: %w", manager, errLostRace, err)
		}

		if err != nil {
			return fmt.Errorf("failed to send the apply of the field manager %s: %w", manager, err)
		}

		incident.ResourceVersion, incident.Generation = reply.GetResourceVersion(), reply.GetGeneration()
	}

	return nil
}

// emptyIncident returns the empty Incident of the node in memory: its nodeMeta with no UID, and four empty entries.
func (s *IncidentService) emptyIncident(node string) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{Spec: v1alpha1.IncidentSpec{NodeMeta: &v1alpha1.NodeMeta{Name: node}}}
	incident.Name = node

	for _, entryType := range entryTypes {
		entry := v1alpha1.IncidentEntry{Type: entryType}
		if !s.deviceEntry(entryType) {
			entry.Selector = &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
		}

		incident.Spec.Incidents = append(incident.Spec.Incidents, entry)
	}

	return incident
}

// deviceEntry reports whether an entry of the type is a device failure, whose impacts name their devices.
func (s *IncidentService) deviceEntry(entryType v1alpha1.IncidentType) bool {
	return entryType == v1alpha1.IncidentTypeDeviceFailed || entryType == v1alpha1.IncidentTypeDeviceDegraded
}
