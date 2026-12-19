package controller

// This file says what the cache of the quarantine stage keeps of the Incidents and of the Nodes. The cache of
// production and the caches of the specs get the same options from CacheOptions.

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// CacheOptions returns the options of the cache of the manager of the stage. keys are the label and annotation keys of
// the Nodes that the stage reads: NodeKeys gives them for the quarantine sections of the policies. The cache keeps only
// what the stage reads (see cachedIncident and NodeTransform), and no managed fields.
func CacheOptions(keys nodecache.Keys) cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}: {Transform: stage.TransformIncident(cachedIncident)},
			&v1.Node{}:           {Transform: NodeTransform(keys)},
		},
	}
}

// cachedIncident returns the part of incident that the stage reads. Each cache keeps the part of stage.CachedIncident.
// The stage also reads:
//   - the creation time, for the metrics of the recovery at the release;
//   - its own finalizer;
//   - the failures of the spec: a rule of a policy can read each field of a failure;
//   - the quarantine section, its own section of the status.
//
// The cache drops the labels, the annotations, the node UID and the other sections of the status. The release reads
// the revalidation stage only through the condition Revalidated.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.CreationTimestamp = incident.CreationTimestamp
	kept.Finalizers = stage.OwnFinalizer(incident.Finalizers, v1alpha1.QuarantineFinalizer)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Quarantine = incident.Status.Quarantine

	return kept
}

// NodeKeys returns the label and annotation keys of the Nodes that the stage reads: the keys that the Node rules of
// the rules with a quarantine section read, and the label keys of these sections. A rule that reads the labels or the
// annotations as a whole keeps all of them.
func NodeKeys(policies *pipelinepolicy.Policies) nodecache.Keys {
	keys := nodecache.NewPruningKeys()

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Quarantine) {
		for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
			if r.Kind == v1alpha1.RuleKindNode {
				keys.AddNodeExpression(r.Expression)
			}
		}

		if label := rule.Section.Label; label != nil {
			keys.AddLabel(label.Key)
		}
	}

	return keys
}

// NodeTransform returns the transform of the Nodes in the cache of the stage. It keeps what the stage reads (see
// cachedNode), and it drops the status and the managed fields. The rules cannot read the managed fields, as
// nodecache.StripForRules says.
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
func NodeTransform(keys nodecache.Keys) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		node, ok := obj.(*v1.Node)
		if !ok {
			return nil, fmt.Errorf("expected node object, got %T", obj)
		}

		return cachedNode(node, keys), nil
	}
}

// cachedNode returns the part of node that the stage reads:
//   - the name, the UID and the resourceVersion. A rule can read each field of the metadata, so a Node rule also keeps
//     the other metadata;
//   - the spec, with the cordon and the taints;
//   - the labels and the annotations that keys names;
//   - the labels that the field manager of the stage owns. A quarantine of an earlier policy can hold such a label,
//     and its release removes it;
//   - the labels of extra, the label keys of a record (see nodeClient.withRecordedLabels).
//
// With a Node rule, a nil map stays nil, and a map that is not nil stays not nil. Thus a rule sees the map as the API
// server gives it. With no Node rule, an empty map becomes nil.
func cachedNode(node *v1.Node, keys nodecache.Keys, extra ...string) *v1.Node {
	objectMeta := metav1.ObjectMeta{Name: node.Name, UID: node.UID, ResourceVersion: node.ResourceVersion}
	if keys.HasNodeRule() {
		objectMeta = *node.ObjectMeta.DeepCopy()
		objectMeta.ManagedFields = nil
	}

	objectMeta.Labels = withoutEmpty(keys.RetainLabels(node.Labels, append(ownLabels(node.ManagedFields), extra...)),
		keys)
	objectMeta.Annotations = withoutEmpty(keys.RetainAnnotations(node.Annotations, nil), keys)

	return &v1.Node{ObjectMeta: objectMeta, Spec: node.Spec}
}

// withoutEmpty returns in, or nil for an empty map when no Node rule exists. For a nil map, a guard of a rule such as
// `"pool" in node.metadata.labels` fails with "no such key", and does not give false. So with a Node rule, an empty
// map stays empty.
// NVSentinel: node-drainer/pkg/informers/informers.go: withoutEmpty
func withoutEmpty(in map[string]string, keys nodecache.Keys) map[string]string {
	if len(in) > 0 || keys.HasNodeRule() {
		return in
	}

	return nil
}

// ownLabels returns the keys of the labels that the field manager of the stage owns, from the managed fields of a
// Node. The merge patches of the stage give them to the field manager Name.
func ownLabels(managedFields []metav1.ManagedFieldsEntry) []string {
	var keys []string

	for _, entry := range managedFields {
		if entry.Manager != Name || entry.FieldsV1 == nil {
			continue
		}

		var fields struct {
			Metadata struct {
				Labels map[string]json.RawMessage `json:"f:labels"`
			} `json:"f:metadata"`
		}

		if err := json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields); err != nil {
			continue
		}

		for field := range fields.Metadata.Labels {
			if key, found := strings.CutPrefix(field, "f:"); found {
				keys = append(keys, key)
			}
		}
	}

	return keys
}
