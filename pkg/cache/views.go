package cache

import (
	"context"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// QuarantineView returns the view of the quarantine controller, with keys, the Node keys of its rules.
func QuarantineView(keys nodecache.Keys) ctrlcache.Options {
	return view(map[client.Object]toolscache.TransformFunc{
		&v1alpha1.Incident{}: transformIncident(QuarantineIncident),
		&corev1.Node{}:       quarantineNodeTransform(keys),
	})
}

// DrainerView returns the view of the drainer, for the Node keys and the pod label keys of its rules.
func DrainerView(nodeKeys nodecache.Keys, podLabelKeys []string) ctrlcache.Options {
	return view(map[client.Object]toolscache.TransformFunc{
		&v1alpha1.Incident{}:        transformIncident(DrainerIncident),
		&corev1.Pod{}:               drainerPodTransform(podLabelKeys...),
		&corev1.Node{}:              drainerNodeTransform(nodeKeys),
		&resourcev1.ResourceClaim{}: resourceClaimTransform,
	})
}

// RemediationView returns the view of the remediation controller.
func RemediationView() ctrlcache.Options {
	return view(map[client.Object]toolscache.TransformFunc{
		&v1alpha1.Incident{}:           transformIncident(RemediationIncident),
		&v1alpha1.RemediationRequest{}: remediationRequest,
	})
}

// RevalidationView returns the view of the revalidation controller.
func RevalidationView() ctrlcache.Options {
	return view(map[client.Object]toolscache.TransformFunc{
		&v1alpha1.Incident{}:          transformIncident(RevalidationIncident),
		&v1alpha1.ValidationRequest{}: revalidationRequest,
	})
}

// LifecycleView returns the view of the three reconcilers of the lifecycle controller.
func LifecycleView() ctrlcache.Options {
	return view(map[client.Object]toolscache.TransformFunc{
		&corev1.Pod{}:                 gangPodTransform,
		&corev1.Node{}:                lifecycleNode,
		&v1alpha1.ValidationRequest{}: lifecycleValidationRequest,
	})
}

// TTLView returns the view of the TTL controller.
func TTLView() ctrlcache.Options {
	return view(map[client.Object]toolscache.TransformFunc{
		&v1alpha1.Incident{}: transformIncident(ttlIncident),
		&corev1.Node{}:       ttlNode,
	})
}

// NodeConditionsView returns the view of the node condition controller.
func NodeConditionsView() ctrlcache.Options {
	return view(map[client.Object]toolscache.TransformFunc{
		&v1alpha1.Incident{}: transformIncident(nodeConditionsIncident),
		&corev1.Node{}:       nodeConditionsNode,
	})
}

// TestObjectOptions returns the options of the cache of the test resources in namespace, or in all if it is empty.
func TestObjectOptions(namespace string) ctrlcache.Options {
	options := ctrlcache.Options{DefaultTransform: ctrlcache.TransformStripManagedFields()}
	if namespace != "" {
		options.DefaultNamespaces = map[string]ctrlcache.Config{namespace: {}}
	}

	return options
}

// view returns the cache options with transforms, by kind, and with no managed fields.
func view(transforms map[client.Object]toolscache.TransformFunc) ctrlcache.Options {
	byObject := map[client.Object]ctrlcache.ByObject{}
	for obj, transform := range transforms {
		byObject[obj] = ctrlcache.ByObject{Transform: transform}
	}

	return ctrlcache.Options{DefaultTransform: ctrlcache.TransformStripManagedFields(), ByObject: byObject}
}

// View reads the cache of the controller-manager for one controller, and gives it only the fields of its view.
type View struct {
	ctrlcache.Cache

	// views are the transforms of the view, by the type of the object.
	views map[reflect.Type]toolscache.TransformFunc
}

// NewView returns the view of shared that the transforms of view give.
func NewView(shared ctrlcache.Cache, view ctrlcache.Options) *View {
	views := map[reflect.Type]toolscache.TransformFunc{}

	for obj, byObject := range view.ByObject {
		if byObject.Transform != nil {
			views[reflect.TypeOf(obj)] = byObject.Transform
		}
	}

	return &View{Cache: shared, views: views}
}

// Get reads the object of key from the shared cache into obj, with the fields of the view.
func (c *View) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Cache.Get(ctx, key, obj, opts...); err != nil {
		return err
	}

	return c.view(obj)
}

// List reads the objects of list from the shared cache, each with the fields of the view.
func (c *View) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Cache.List(ctx, list, opts...); err != nil {
		return err
	}

	return meta.EachListItem(list, func(item runtime.Object) error {
		obj, ok := item.(client.Object)
		if !ok {
			return nil
		}

		return c.view(obj)
	})
}

// view replaces obj with the fields that the view keeps of it.
func (c *View) view(obj client.Object) error {
	transform, ok := c.views[reflect.TypeOf(obj)]
	if !ok {
		return nil
	}

	kept, err := transform(obj)
	if err != nil {
		return err
	}

	reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(kept).Elem())

	return nil
}
