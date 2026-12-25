package cache

import (
	"context"
	"fmt"
	"slices"

	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// ResourceSliceNodeIndex is the field index of the ResourceSlices by the name of their node.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSliceNodeNameField
const ResourceSliceNodeIndex = "spec.nodeName"

// ResourceSliceWatch returns what the NewNode rules and the readiness criteria read of the ResourceSlices.
func ResourceSliceWatch(newNodeRules []lifecyclepolicy.Rule, criteria *readiness.Criteria) celrule.ResourceSliceWatch {
	var expressions []string

	for _, rule := range newNodeRules {
		for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
			expressions = append(expressions, r.Expression)
		}
	}

	if criteria != nil {
		for _, criterion := range criteria.Items {
			expressions = append(expressions, criterion.Expression)
		}
	}

	watch, err := celrule.WatchResourceSlices(expressions)
	if err != nil {
		klog.ErrorS(err, "The cache keeps the ResourceSlices of every driver: an expression does not check")

		return celrule.ResourceSliceWatch{Enabled: true}
	}

	return watch
}

// resourceSliceTransform keeps a ResourceSlice of drivers whole, and of another driver its identity, driver and node.
func resourceSliceTransform(drivers []string) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		slice, ok := obj.(*resourcev1.ResourceSlice)
		if !ok {
			return nil, fmt.Errorf("expected a ResourceSlice, got %T", obj)
		}

		// needed by newnode, validation and newnodegate: the slices of the drivers that the rules and the criteria read
		if drivers == nil || slices.Contains(drivers, slice.Spec.Driver) {
			kept := slice.DeepCopy()
			kept.ManagedFields = nil

			return kept, nil
		}

		// needed by newnode, validation and newnodegate: the driver and the node of each other slice
		return &resourcev1.ResourceSlice{
			TypeMeta: slice.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{
				Name:            slice.Name,
				UID:             slice.UID,
				ResourceVersion: slice.ResourceVersion,
			},
			Spec: resourcev1.ResourceSliceSpec{Driver: slice.Spec.Driver, NodeName: slice.Spec.NodeName},
		}, nil
	}
}

// SetupResourceSliceIndex indexes the ResourceSlices of cache by node, when the rules or the criteria read them.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: SetupResourceSliceIndex
func SetupResourceSliceIndex(
	ctx context.Context,
	cache ctrlcache.Cache,
	newNodeRules []lifecyclepolicy.Rule,
	criteria *readiness.Criteria,
) error {
	if !ResourceSliceWatch(newNodeRules, criteria).Enabled {
		return nil
	}

	err := cache.IndexField(ctx, &resourcev1.ResourceSlice{}, ResourceSliceNodeIndex, resourceSliceNode)
	if err != nil {
		return fmt.Errorf("failed to index the ResourceSlices by node: %w", err)
	}

	return nil
}

// resourceSliceNode returns the node of a ResourceSlice of one node, the value of ResourceSliceNodeIndex, or none.
func resourceSliceNode(obj client.Object) []string {
	if nodeName := ResourceSliceNodeName(obj); len(nodeName) != 0 {
		return []string{nodeName}
	}

	return nil
}

// ResourceSlicesOf returns the ResourceSlices of the node, from the index of the cache of reader.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: listResourceSlicesForNode
func ResourceSlicesOf(ctx context.Context, reader client.Reader, nodeName string) ([]resourcev1.ResourceSlice, error) {
	var resourceSlices resourcev1.ResourceSliceList

	err := reader.List(ctx, &resourceSlices, client.MatchingFields{ResourceSliceNodeIndex: nodeName})
	if err != nil {
		return nil, fmt.Errorf("failed to list the ResourceSlices of node %s: %w", nodeName, err)
	}

	return resourceSlices.Items, nil
}

// ResourceSliceNodeName returns the node of a ResourceSlice of one node, or "".
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSliceNodeName
func ResourceSliceNodeName(obj client.Object) string {
	resourceSlice, ok := obj.(*resourcev1.ResourceSlice)
	if !ok || resourceSlice.Spec.NodeName == nil {
		return ""
	}

	return *resourceSlice.Spec.NodeName
}

// ResourceSliceDriverPredicate passes the events of the ResourceSlices of drivers, or of each driver for nil.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: resourceSliceDriverPredicate
func ResourceSliceDriverPredicate(drivers []string) predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		resourceSlice, ok := obj.(*resourcev1.ResourceSlice)

		return ok && (drivers == nil || slices.Contains(drivers, resourceSlice.Spec.Driver))
	})
}
