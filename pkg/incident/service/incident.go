package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	applyrequest "k8s.io/client-go/util/apply"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/ratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// errLostRace means that another write changed the Incident after the read: the caller sends the call again.
var errLostRace = fmt.Errorf("another write changed the Incident: %w", sharederrors.ErrConflict)

// entryTypes are the entries of the empty Incident, in order: the API server writes no node group.
var entryTypes = []incidentv1alpha1.IncidentType{
	incidentv1alpha1.IncidentTypeDeviceFailed,
	incidentv1alpha1.IncidentTypeDeviceDegraded,
	incidentv1alpha1.IncidentTypeNodeFailed,
	incidentv1alpha1.IncidentTypeNodeDegraded,
}

// processIncidents writes the full state of each reason that a call names into the Incident of the node.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.applyNode
func (s *IncidentService) processIncidents(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
) error {
	unresolved, named := s.convertCall(ctx, nodeName, agent, incidents)
	if len(named) == 0 {
		incidentWrites.WithLabelValues(writeUnchanged).Inc()

		return nil
	}

	live, err := s.readIncident(ctx, nodeName)
	if err != nil {
		return fmt.Errorf("failed to read the Incident: %w", err)
	}

	merged := live.DeepCopy()
	changes := changeMarks{}

	if err := s.mergeUnresolved(merged, unresolved, changes); err != nil {
		return fmt.Errorf("failed to merge the unresolved impacts: %w", err)
	}

	if err := s.mergeResolved(merged, agent, unresolved, named, incidents, changes); err != nil {
		return fmt.Errorf("failed to resolve the impacts: %w", err)
	}

	s.skipUnselected(ctx, live, merged, unresolved, changes)

	if err := s.writeChanges(ctx, agent, live, merged, changes, incidents); err != nil {
		return fmt.Errorf("failed to write the changes of the call: %w", err)
	}

	return nil
}

// convertCall returns the unresolved impacts of a call, in an entry of each type, and the reasons that the call names.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/batch.go: batch.apply
func (s *IncidentService) convertCall(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
) ([]incidentv1alpha1.IncidentEntry, []string) {
	unresolved := make([]incidentv1alpha1.IncidentEntry, 0, len(entryTypes))
	for _, entryType := range entryTypes {
		unresolved = append(unresolved, incidentv1alpha1.IncidentEntry{Type: entryType})
	}

	var named []string

	for _, incident := range incidents {
		if s.shouldSkip(ctx, incident) {
			continue
		}

		if !slices.Contains(named, incident.GetReason()) {
			named = append(named, incident.GetReason())
		}

		if incident.GetStatus() == incidentv1.IncidentStatus_RESOLVED {
			continue
		}

		for _, reported := range incident.GetImpact() {
			entryType, impact := s.impactOf(agent, incident, convert.Entity(nodeName, reported))
			unresolvedEntry := &unresolved[slices.Index(entryTypes, entryType)]
			unresolvedEntry.Impact, _ = s.put(unresolvedEntry.Impact, impact)
		}
	}

	return unresolved, named
}

// readIncident returns the live Incident of the node, or the empty Incident of the node when the node has none.
func (s *IncidentService) readIncident(ctx context.Context, nodeName string) (*incidentv1alpha1.Incident, error) {
	live := &incidentv1alpha1.Incident{}

	err := s.incidents.Get().
		Resource(sharedtypes.IncidentsResource).
		Name(nodeName).
		MaxRetries(0).
		Do(ctx).
		Into(live)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return s.emptyIncident(nodeName), nil
		}

		return nil, err
	}

	return live, nil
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

// impactOf returns the entry type and the CR impact of the entity of a CRITICAL or WARNING incident of the agent.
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
		Revision:        1,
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

// put returns the impacts with the unresolved impact at its key, with a new revision after a resolve, and a change.
func (s *IncidentService) put(
	impacts []incidentv1alpha1.Impact,
	impact incidentv1alpha1.Impact,
) ([]incidentv1alpha1.Impact, bool) {
	stored := impactIndex(impacts, &impact)
	if stored < 0 {
		return append(impacts, impact), true
	}

	impact.Revision = impacts[stored].Revision
	if impacts[stored].Resolved {
		impact.Revision++
	}

	changed := !apiequality.Semantic.DeepEqual(impacts[stored], impact)
	impacts[stored] = impact

	return impacts, changed
}

// mergeUnresolved checks each unresolved impact of the call, merges it into its entry, and marks a change: loop 1.
func (s *IncidentService) mergeUnresolved(
	merged *incidentv1alpha1.Incident,
	unresolved []incidentv1alpha1.IncidentEntry,
	changes changeMarks,
) error {
	for _, unresolvedEntry := range unresolved {
		if len(unresolvedEntry.Impact) == 0 {
			continue
		}

		entry := findEntry(merged, unresolvedEntry.Type)
		if entry == nil {
			return fmt.Errorf("%w: the Incident has no entry %s", ErrRefused, unresolvedEntry.Type)
		}

		for _, impact := range unresolvedEntry.Impact {
			stored := impactIndex(entry.Impact, &impact)
			ladderChanged := stored >= 0 && !slices.Equal(entry.Impact[stored].RecoveryLadder, impact.RecoveryLadder)
			overCap := stored < 0 && s.impactCount(merged) >= incidentv1alpha1.MaxEntities

			switch {
			case ladderChanged:
				return fmt.Errorf(
					"%w: the recovery ladder of the entity %q, the reason %q and the agent %q is immutable",
					ErrRefused,
					impact.Entity,
					impact.Reason,
					impact.Agent,
				)
			case overCap:
				return fmt.Errorf(
					"%w: the call adds the impact of the entity %q and the reason %q, and an Incident has at most %d impacts",
					ErrRefused,
					impact.Entity,
					impact.Reason,
					incidentv1alpha1.MaxEntities,
				)
			}

			var changed bool
			if entry.Impact, changed = s.put(entry.Impact, impact); changed {
				changes.mark(unresolvedEntry.Type, &impact)
			}
		}
	}

	return nil
}

// impactCount returns the number of the impacts of the Incident, with no copy of the incident controller.
func (s *IncidentService) impactCount(incident *incidentv1alpha1.Incident) int {
	count := 0

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if impact.Agent != incidentv1alpha1.CopyAgent {
				count++
			}
		}
	}

	return count
}

// mergeResolved resolves and marks each unresolved impact of the agent of a named reason that the call lacks: loop 1.
func (s *IncidentService) mergeResolved(
	merged *incidentv1alpha1.Incident,
	agent string,
	unresolved []incidentv1alpha1.IncidentEntry,
	named []string,
	incidents []*incidentv1.Incident,
	changes changeMarks,
) error {
	for i := range merged.Spec.Incidents {
		entry := &merged.Spec.Incidents[i]

		for j := range entry.Impact {
			impact := &entry.Impact[j]

			unresolvedOfNamedReason := impact.Agent == agent && !impact.Resolved && slices.Contains(named, impact.Reason)
			if !unresolvedOfNamedReason || unresolvedInCall(unresolved, impact) {
				continue
			}

			if len(impact.ValidationTests) == 0 {
				impact.Resolved = true
				changes.mark(entry.Type, impact)

				continue
			}

			if s.namesInResolved(merged.Name, incidents, impact) {
				return fmt.Errorf(
					"%w: a RESOLVED report for the impact %q of %q, which has validation tests",
					ErrRefused,
					impact.Reason,
					impact.Entity,
				)
			}
		}
	}

	return nil
}

// unresolvedInCall reports whether an unresolved impact of the call has the key of the impact.
func unresolvedInCall(unresolved []incidentv1alpha1.IncidentEntry, impact *incidentv1alpha1.Impact) bool {
	for _, unresolvedEntry := range unresolved {
		if impactIndex(unresolvedEntry.Impact, impact) >= 0 {
			return true
		}
	}

	return false
}

// namesInResolved reports whether the RESOLVED incident of the reason of the impact names its node or device entity.
func (s *IncidentService) namesInResolved(
	nodeName string,
	incidents []*incidentv1.Incident,
	impact *incidentv1alpha1.Impact,
) bool {
	for _, incident := range incidents {
		resolvedOfReason := incident.GetStatus() == incidentv1.IncidentStatus_RESOLVED &&
			!incident.GetDryRun() &&
			incident.GetReason() == impact.Reason
		if !resolvedOfReason {
			continue
		}

		for _, reported := range incident.GetImpact() {
			if s.deviceEntity(convert.Entity(nodeName, reported)) == impact.Entity {
				return true
			}
		}
	}

	return false
}

// skipUnselected reverts the unresolved impacts of the call in each entry that no rule selects, and keeps the resolves.
func (s *IncidentService) skipUnselected(
	ctx context.Context,
	live *incidentv1alpha1.Incident,
	merged *incidentv1alpha1.Incident,
	unresolved []incidentv1alpha1.IncidentEntry,
	changes changeMarks,
) {
	for _, unresolvedEntry := range unresolved {
		if len(unresolvedEntry.Impact) == 0 {
			continue
		}

		entry := findEntry(merged, unresolvedEntry.Type)
		if !s.shouldSkipEntry(ctx, entry) {
			continue
		}

		liveImpacts := findEntry(live, unresolvedEntry.Type).Impact

		for _, impact := range unresolvedEntry.Impact {
			entry.Impact = revertUnresolved(entry.Impact, liveImpacts, &impact)
			changes.unmark(unresolvedEntry.Type, &impact)
		}
	}
}

// shouldSkipEntry reports whether the merged entry drops the unresolved impacts of the call, and logs it: no rule.
func (s *IncidentService) shouldSkipEntry(ctx context.Context, merged *incidentv1alpha1.IncidentEntry) bool {
	logger := klog.FromContext(ctx)

	if s.policies == nil {
		return false
	}

	policies, err := pipelinepolicy.MatchingPolicies(ctx, s.policies, merged)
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

// revertUnresolved returns the impacts with the impact of the key of unresolved as it is live, or with none when new.
func revertUnresolved(
	impacts []incidentv1alpha1.Impact,
	liveImpacts []incidentv1alpha1.Impact,
	unresolved *incidentv1alpha1.Impact,
) []incidentv1alpha1.Impact {
	merged := impactIndex(impacts, unresolved)
	live := impactIndex(liveImpacts, unresolved)

	if live < 0 {
		return slices.Delete(impacts, merged, merged+1)
	}

	impacts[merged] = liveImpacts[live]

	return impacts
}

// findEntry returns the entry of the type of the Incident, or nil.
func findEntry(
	incident *incidentv1alpha1.Incident,
	entryType incidentv1alpha1.IncidentType,
) *incidentv1alpha1.IncidentEntry {
	for i := range incident.Spec.Incidents {
		if incident.Spec.Incidents[i].Type == entryType {
			return &incident.Spec.Incidents[i]
		}
	}

	return nil
}

// impactIndex returns the index of the impact with the key of key in impacts: the entity, the reason and the agent.
func impactIndex(impacts []incidentv1alpha1.Impact, key *incidentv1alpha1.Impact) int {
	for i := range impacts {
		sameKey := impacts[i].Entity == key.Entity && impacts[i].Reason == key.Reason && impacts[i].Agent == key.Agent
		if sameKey {
			return i
		}
	}

	return -1
}

// unresolvedIn reports whether an entry of the types of the Incident has the impact, by its key, unresolved.
func (s *IncidentService) unresolvedIn(
	incident *incidentv1alpha1.Incident,
	impact incidentv1alpha1.Impact,
	ofTypes ...incidentv1alpha1.IncidentType,
) bool {
	for _, entry := range incident.Spec.Incidents {
		if !slices.Contains(ofTypes, entry.Type) {
			continue
		}

		stored := impactIndex(entry.Impact, &impact)
		if stored >= 0 && !entry.Impact[stored].Resolved {
			return true
		}
	}

	return false
}

// writeChanges creates an absent Incident, and applies the field manager of each marked impact: loop 2.
func (s *IncidentService) writeChanges(
	ctx context.Context,
	agent string,
	live *incidentv1alpha1.Incident,
	merged *incidentv1alpha1.Incident,
	changes changeMarks,
	incidents []*incidentv1.Incident,
) error {
	applies := changes.applies(agent, merged)
	if len(applies) == 0 {
		incidentWrites.WithLabelValues(writeUnchanged).Inc()

		return nil
	}

	created := live.ResourceVersion == ""
	target := merged.DeepCopy()

	if created {
		empty, err := s.createIncident(ctx, merged.Name)
		if err != nil {
			return fmt.Errorf("failed to create the Incident: %w", err)
		}

		target = empty
	}

	ctx, span := s.startWrite(ctx, target, created)
	err := s.applyManagers(ctx, target, agent, applies)
	s.endWrite(span, target, err)

	if err != nil {
		return fmt.Errorf("failed to apply the changes: %w", err)
	}

	klog.FromContext(ctx).V(2).Info("Applied the call to the Incident", "applies", len(applies))
	s.recordWrite(ctx, live, merged, agent, incidents)

	return nil
}

// createIncident creates the empty Incident of the node, which its Node owns, with the UID of the Node, and returns it.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.write
func (s *IncidentService) createIncident(ctx context.Context, nodeName string) (*incidentv1alpha1.Incident, error) {
	nodeUID, err := s.nodeUID(ctx, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to get the UID of the Node: %w", err)
	}

	created := s.emptyIncident(nodeName)
	created.Spec.NodeMeta.UID = nodeUID
	created.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion: corev1.SchemeGroupVersion.String(),
			Kind:       "Node",
			Name:       nodeName,
			UID:        nodeUID,
		},
	}

	err = s.incidents.Post().
		Resource(sharedtypes.IncidentsResource).
		Param("fieldManager", sharedtypes.IncidentService).
		Body(created).
		MaxRetries(0).
		Do(ctx).
		Into(created)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("failed to send the create: %w: %w", errLostRace, err)
		}

		return nil, fmt.Errorf("failed to send the create: %w", err)
	}

	logger := klog.FromContext(ctx)
	logger.V(2).Info("Created the empty Incident", "incident", created.Name)

	return created, nil
}

// nodeUID returns the UID of the Node from the metadata that nodes reads, or ErrNoNode when nodes has no such Node.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: Writer.nodeUID
func (s *IncidentService) nodeUID(ctx context.Context, nodeName string) (types.UID, error) {
	metadata := healthcache.NodeMetadata()

	err := s.nodes.Get(ctx, client.ObjectKey{Name: nodeName}, metadata)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", sharederrors.ErrNoNode
		}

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

		reply, err := s.applySpec(ctx, incident, spec, manager)
		if err != nil {
			if apierrors.IsConflict(err) {
				return fmt.Errorf("failed to send the apply of the field manager %s: %w: %w", manager, errLostRace, err)
			}

			return fmt.Errorf("failed to send the apply of the field manager %s: %w", manager, err)
		}

		incident.ResourceVersion = reply.ResourceVersion
		incident.Generation = reply.Generation
	}

	return nil
}

// applySpec applies spec to incident as manager, with force and the resourceVersion of incident, and returns the reply.
func (s *IncidentService) applySpec(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	spec *incidentv1alpha1.IncidentSpec,
	manager string,
) (*incidentv1alpha1.Incident, error) {
	apply, err := kubeclient.SpecApply(s.incidentKind, incident, spec, true)
	if err != nil {
		return nil, err
	}

	request, err := applyrequest.NewRequest(s.incidents, apply)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the apply of %s: %w", incident.Name, err)
	}

	reply := &incidentv1alpha1.Incident{}

	err = request.
		Resource(sharedtypes.IncidentsResource).
		Name(incident.Name).
		Param("fieldManager", manager).
		Param("force", "true").
		MaxRetries(0).
		Do(ctx).
		Into(reply)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the spec of %s: %w", incident.Name, err)
	}

	return reply, nil
}

// recordWrite counts a write, and commits the tokens of the secondary limits of the impacts that it changed.
func (s *IncidentService) recordWrite(
	ctx context.Context,
	live *incidentv1alpha1.Incident,
	merged *incidentv1alpha1.Incident,
	agent string,
	incidents []*incidentv1.Incident,
) {
	result := writeUpdated
	if live.ResourceVersion == "" {
		result = writeCreated
	}

	incidentWrites.WithLabelValues(result).Inc()

	changed := s.changedImpacts(live, merged, agent, incidents)
	ratelimit.ReservationsFromContext(ctx).Commit(changed...)
	impactChanges.Add(float64(len(changed)))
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
