package gang

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// Name is the name of the preflight controller in the logs and the metrics, and the field manager of its writes.
const Name = "preflight"

// Reconciler writes the gang ConfigMaps of the preflight checks: the size of each gang, and its peers.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController
type Reconciler struct {
	// client reads the pods from the cache, and applies the gang ConfigMaps.
	client client.Client
	// reader reads the PodGroups from the API server, with the account of the controller.
	reader client.Reader
	// mapper gives the kinds of the PodGroups.
	mapper meta.RESTMapper
	// discoverers are the gang discoveries of the Preflight rules, by the name of the rule.
	discoverers map[string]*Discoverer
}

// NewReconciler returns a Reconciler with the manager client c, the API reader, the REST mapper and the discoverers.
// NVSentinel: preflight/pkg/controller/gang_controller.go: NewGangController
func NewReconciler(c client.Client, reader client.Reader, mapper meta.RESTMapper,
	discoverers map[string]*Discoverer) *Reconciler {
	return &Reconciler{client: c, reader: reader, mapper: mapper, discoverers: discoverers}
}

// SetupWithManager registers the controller with mgr: a gang pod that gets an IP, or a new IP, queues its gang.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.SetupWithManager
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(gangOfPod)).
		WithEventFilter(podIPChangedPredicate()).
		Complete(r); err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// podIPChangedPredicate returns a predicate that selects the gang pods whose IP changes.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.podIPChangedPredicate
func podIPChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			pod, ok := e.Object.(*corev1.Pod)
			if !ok {
				return false
			}

			return cache.HasGangConfigVolume(pod) && pod.Status.PodIP != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, ok := e.ObjectOld.(*corev1.Pod)
			if !ok {
				return false
			}

			newPod, ok := e.ObjectNew.(*corev1.Pod)
			if !ok {
				return false
			}

			return cache.HasGangConfigVolume(newPod) &&
				oldPod.Status.PodIP != newPod.Status.PodIP &&
				newPod.Status.PodIP != ""
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
		GenericFunc: func(_ event.GenericEvent) bool {
			return false
		},
	}
}

// gangOfPod returns the request of the gang ConfigMap that the gang volume of the pod mounts.
// NVSentinel: preflight/pkg/controller/gang_controller.go: webhookConfigMapName
func gangOfPod(_ context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}

	name := cache.GangConfigMap(pod)
	if name == "" {
		return nil
	}

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: pod.Namespace, Name: name}}}
}

// Reconcile applies the gang ConfigMap of req: the size of the PodGroup of the gang, and the peers of its pods.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.Reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	pods := &corev1.PodList{}
	if err := r.client.List(ctx, pods, client.InNamespace(req.Namespace),
		client.MatchingFields{cache.GangIndex: req.Name}); err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to list the pods of the gang: %w", err)
	}

	members := livePods(pods.Items)
	if len(members) == 0 {
		logger.V(2).Info("No pod of the gang runs or waits to run, so the gang ConfigMap stays as it is")

		return reconcile.Result{}, nil
	}

	rule, podGroup, err := gangOf(members)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to read the records of the pods of the gang: %w", err)
	}

	discoverer, ok := r.discoverers[rule]
	if !ok {
		return reconcile.Result{}, fmt.Errorf("the pods of the gang name the Preflight rule %s, which has no gang "+
			"discovery in the LifecyclePolicies that the controller-manager read at its start", rule)
	}

	configMap, err := r.desired(ctx, req, discoverer, podGroup, members)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to make the gang ConfigMap: %w", err)
	}

	if err := r.client.Apply(ctx, configMap, client.FieldOwner(Name), client.ForceOwnership); err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to apply the gang ConfigMap: %w", err)
	}

	logger.V(2).Info("Applied the gang ConfigMap", "gangID", configMap.Data[DataKeyGangID],
		"expectedCount", configMap.Data[DataKeyExpectedCount], "pods", len(members))

	return reconcile.Result{}, nil
}

// livePods returns the pods that run or wait to run, with no deletion time: the members of a gang.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer.DiscoverPeers
func livePods(pods []corev1.Pod) []*corev1.Pod {
	var members []*corev1.Pod

	for i := range pods {
		p := &pods[i]

		if p.DeletionTimestamp != nil || (p.Status.Phase != corev1.PodRunning && p.Status.Phase != corev1.PodPending) {
			continue
		}

		members = append(members, p)
	}

	return members
}

// gangOf returns the rule and the PodGroup in the records of the members, or an error for an absent or other record.
func gangOf(members []*corev1.Pod) (rule, podGroup string, err error) {
	for _, member := range members {
		memberRule := member.Annotations[v1alpha1.PreflightRuleAnnotation]
		memberPodGroup := member.Annotations[v1alpha1.PreflightPodGroupAnnotation]

		if memberRule == "" || memberPodGroup == "" {
			return "", "", fmt.Errorf("the pod %s has the gang volume, and no record of its Preflight rule or its "+
				"PodGroup", member.Name)
		}

		if rule == "" {
			rule, podGroup = memberRule, memberPodGroup

			continue
		}

		if memberRule != rule || memberPodGroup != podGroup {
			return "", "", fmt.Errorf("the pod %s names the Preflight rule %s and the PodGroup %s, and the pod %s "+
				"names the Preflight rule %s and the PodGroup %s", members[0].Name, rule, podGroup, member.Name,
				memberRule, memberPodGroup)
		}
	}

	return rule, podGroup, nil
}

// desired reads the PodGroup, and returns the gang ConfigMap of req with the size, the peers and the PodGroup as owner.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.RegisterPeerInConfigMap
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.updateConfigMap
func (r *Reconciler) desired(ctx context.Context, req reconcile.Request, discoverer *Discoverer, podGroupName string,
	members []*corev1.Pod) (*corev1ac.ConfigMapApplyConfiguration, error) {
	podGroup, err := discoverer.PodGroup(ctx, r.reader, r.mapper, req.Namespace, podGroupName)
	if err != nil {
		return nil, fmt.Errorf("failed to read the PodGroup of the gang: %w", err)
	}

	expectedCount, err := discoverer.MinCount(podGroup)
	if err != nil {
		return nil, fmt.Errorf("failed to find the size of the gang: %w", err)
	}

	var peers []*corev1.Pod

	for _, member := range members {
		if member.Status.PodIP != "" {
			peers = append(peers, member)
		}
	}

	gangID := discoverer.GangID(req.Namespace, podGroupName)
	data := Data(gangID, expectedCount, peers)

	size := 0
	for _, value := range data {
		size += len(value)
	}

	if size > corev1.MaxSecretSize {
		return nil, fmt.Errorf("the data of the gang %s has %d bytes, and a ConfigMap holds at most %d bytes", gangID,
			size, corev1.MaxSecretSize)
	}

	owner := OwnerReference(podGroup)

	return corev1ac.ConfigMap(req.Name, req.Namespace).
		WithLabels(map[string]string{v1alpha1.PreflightLabel: "true"}).
		WithOwnerReferences(metav1ac.OwnerReference().WithAPIVersion(owner.APIVersion).WithKind(owner.Kind).
			WithName(owner.Name).WithUID(owner.UID)).
		WithData(data), nil
}
