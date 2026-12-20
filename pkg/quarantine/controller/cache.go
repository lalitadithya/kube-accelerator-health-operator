package controller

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

// CacheOptions returns the options of the cache of the stage for the Node keys keys, with no managed fields.
func CacheOptions(keys nodecache.Keys) cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}: {Transform: stage.TransformIncident(cachedIncident)},
			&v1.Node{}:           {Transform: NodeTransform(keys)},
		},
	}
}

// cachedIncident returns the part of incident that the stage reads: its creation time, finalizer, failures and section.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.CreationTimestamp = incident.CreationTimestamp
	kept.Finalizers = stage.OwnFinalizer(incident.Finalizers, v1alpha1.QuarantineFinalizer)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Quarantine = incident.Status.Quarantine

	return kept
}

// NodeKeys returns the Node keys that the rules with a quarantine section read, and the label keys of these sections.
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

// NodeTransform returns the transform of the Nodes of the cache, which keeps the part of cachedNode.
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

// cachedNode returns the part of node that the stage reads, with the labels of extra, the label keys of a record.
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

// withoutEmpty returns in, or nil for an empty map when no Node rule exists.
// NVSentinel: node-drainer/pkg/informers/informers.go: withoutEmpty
func withoutEmpty(in map[string]string, keys nodecache.Keys) map[string]string {
	if len(in) > 0 || keys.HasNodeRule() {
		return in
	}

	return nil
}

// ownLabels returns the keys of the labels of a Node that the field manager Name owns, from its managed fields.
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
