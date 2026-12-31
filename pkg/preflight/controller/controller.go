package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Reconciler writes the gang ConfigMaps of the preflight checks: the size of each gang, and its peers.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController
type Reconciler struct {
	// client reads the pods from the cache, and creates and applies the gang ConfigMaps.
	client client.Client
	// apiReader reads the PodGroups and the gang ConfigMaps from the API server, with the account of the controller.
	apiReader client.Reader
	// mapper gives the kinds of the PodGroups.
	mapper meta.RESTMapper
	// discoverers are the gang discoveries of the Preflight rules, by the name of the rule.
	discoverers map[string]*gang.Discoverer
}

// NewReconciler returns a Reconciler with the manager client, the API reader, the REST mapper and the discoverers.
// NVSentinel: preflight/pkg/controller/gang_controller.go: NewGangController
func NewReconciler(
	kubeClient client.Client,
	apiReader client.Reader,
	mapper meta.RESTMapper,
	discoverers map[string]*gang.Discoverer,
) *Reconciler {
	return &Reconciler{
		client:      kubeClient,
		apiReader:   apiReader,
		mapper:      mapper,
		discoverers: discoverers,
	}
}

// SetupWithManager registers the controller with mgr: a new gang pod, or one that gets a new IP, queues its gang.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.SetupWithManager
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := events.Wrap(
		eventReason,
		&corev1.ConfigMap{},
		mgr.GetAPIReader(),
		mgr.GetEventRecorder(sharedtypes.PreflightController),
		r,
	)
	traced := stage.TracedBy(sharedtypes.PreflightController, nil, withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.PreflightController).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(gangOfPod)).
		WithEventFilter(gangPodPredicate()).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// gangPodPredicate returns a predicate that selects the new pods with PreflightLabel, and those whose IP changes.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.podIPChangedPredicate
func gangPodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(createEvent event.CreateEvent) bool {
			pod, ok := createEvent.Object.(*corev1.Pod)
			if !ok {
				return false
			}

			return pod.Labels[incidentv1alpha1.PreflightLabel] == incidentv1alpha1.PreflightLabelValue
		},
		UpdateFunc: func(updateEvent event.UpdateEvent) bool {
			oldPod, ok := updateEvent.ObjectOld.(*corev1.Pod)
			if !ok {
				return false
			}

			newPod, ok := updateEvent.ObjectNew.(*corev1.Pod)
			if !ok {
				return false
			}

			preflightPod := newPod.Labels[incidentv1alpha1.PreflightLabel] == incidentv1alpha1.PreflightLabelValue
			newPodIP := oldPod.Status.PodIP != newPod.Status.PodIP && newPod.Status.PodIP != ""

			return preflightPod && newPodIP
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

	name := healthcache.GangConfigMap(pod)
	if name == "" {
		return nil
	}

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: pod.Namespace, Name: name}}}
}

// Reconcile writes the gang ConfigMap of req: the size of the PodGroup of the gang, and the peers of its pods.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.Reconcile
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	ctx = tracing.Step(ctx, tracing.StepPreconditions)

	pods := &corev1.PodList{}

	err := r.client.List(
		ctx,
		pods,
		client.InNamespace(req.Namespace),
		client.MatchingFields{healthcache.GangIndex: req.Name},
		client.MatchingLabels{incidentv1alpha1.PreflightLabel: incidentv1alpha1.PreflightLabelValue},
	)
	if err != nil {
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
		return reconcile.Result{}, fmt.Errorf(
			"the pods of the gang name the Preflight rule %s, which has no gang discovery",
			rule,
		)
	}

	ctx = tracing.Step(ctx, tracing.StepDecide)

	owner, data, err := r.desired(ctx, req, discoverer, podGroup, members)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to make the gang ConfigMap of the Preflight rule %s: %w", rule, err)
	}

	ctx = tracing.Step(ctx, tracing.StepExecute)

	if err := r.write(ctx, req, owner, data); err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to write the gang ConfigMap: %w", err)
	}

	return reconcile.Result{}, nil
}

// livePods returns the pods that run or wait to run, with no deletion time: the members of a gang.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer.DiscoverPeers
func livePods(pods []corev1.Pod) []*corev1.Pod {
	var members []*corev1.Pod

	for i := range pods {
		pod := &pods[i]

		deleted := pod.DeletionTimestamp != nil
		runsOrWaits := pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending

		if deleted || !runsOrWaits {
			continue
		}

		members = append(members, pod)
	}

	return members
}

// gangOf returns the rule and the PodGroup in the records of the members, or an error for an absent or other record.
func gangOf(members []*corev1.Pod) (rule, podGroup string, err error) {
	for _, member := range members {
		memberRule := member.Annotations[incidentv1alpha1.PreflightRuleAnnotation]
		memberPodGroup := member.Annotations[incidentv1alpha1.PreflightPodGroupAnnotation]

		if memberRule == "" || memberPodGroup == "" {
			return "", "", fmt.Errorf(
				"the pod %s has the gang volume, and no record of its Preflight rule or its PodGroup",
				member.Name,
			)
		}

		if rule == "" {
			rule, podGroup = memberRule, memberPodGroup

			continue
		}

		if memberRule != rule || memberPodGroup != podGroup {
			return "", "", fmt.Errorf(
				"the pod %s names the Preflight rule %s and the PodGroup %s, and the pod %s "+
					"names the Preflight rule %s and the PodGroup %s",
				members[0].Name,
				rule,
				podGroup,
				member.Name,
				memberRule,
				memberPodGroup,
			)
		}
	}

	return rule, podGroup, nil
}

// desired returns the PodGroup as owner and the data of the gang ConfigMap, and fails for a req of another name.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.RegisterPeerInConfigMap
func (r *Reconciler) desired(
	ctx context.Context,
	req reconcile.Request,
	discoverer *gang.Discoverer,
	podGroupName string,
	members []*corev1.Pod,
) (*metav1.OwnerReference, map[string]string, error) {
	gangID := discoverer.GangID(req.Namespace, podGroupName)
	if name := gang.ConfigMapName(gangID); name != req.Name {
		return nil, nil, fmt.Errorf(
			"the gang volume of the pods names the ConfigMap %s, and the gang %s has the ConfigMap %s",
			req.Name,
			gangID,
			name,
		)
	}

	podGroup, err := discoverer.PodGroup(ctx, r.apiReader, r.mapper, req.Namespace, podGroupName)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read the PodGroup of the gang: %w", err)
	}

	expectedCount, err := discoverer.MinCount(ctx, podGroup)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find the size of the gang: %w", err)
	}

	var peers []*corev1.Pod

	for _, member := range members {
		if member.Status.PodIP != "" {
			peers = append(peers, member)
		}
	}

	data := gang.Data(gangID, expectedCount, peers)

	size := 0
	for _, value := range data {
		size += len(value)
	}

	if size > corev1.MaxSecretSize {
		return nil, nil, fmt.Errorf(
			"the data of the gang %s has %d bytes, and a ConfigMap holds at most %d bytes",
			gangID,
			size,
			corev1.MaxSecretSize,
		)
	}

	return gang.OwnerReference(podGroup), data, nil
}

// write creates the gang ConfigMap of req, or applies data to it if it has PreflightLabel and owner, and else fails.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.EnsureConfigMap
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.updateConfigMap
func (r *Reconciler) write(
	ctx context.Context,
	req reconcile.Request,
	owner *metav1.OwnerReference,
	data map[string]string,
) error {
	logger := klog.FromContext(ctx)
	labels := map[string]string{incidentv1alpha1.PreflightLabel: incidentv1alpha1.PreflightLabelValue}

	current := &corev1.ConfigMap{}

	err := r.apiReader.Get(ctx, req.NamespacedName, current)
	if err != nil {
		if apierrors.IsNotFound(err) {
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:            req.Name,
					Namespace:       req.Namespace,
					Labels:          labels,
					OwnerReferences: []metav1.OwnerReference{*owner},
				},
				Data: data,
			}
			if err := r.client.Create(ctx, configMap, client.FieldOwner(sharedtypes.PreflightController)); err != nil {
				return fmt.Errorf("failed to create the gang ConfigMap: %w", err)
			}

			logger.V(2).Info("Created the gang ConfigMap",
				"gangID", data[gang.DataKeyGangID],
				"expectedCount", data[gang.DataKeyExpectedCount])

			return nil
		}

		return fmt.Errorf("failed to get the gang ConfigMap: %w", err)
	}

	labeled := current.Labels[incidentv1alpha1.PreflightLabel] == incidentv1alpha1.PreflightLabelValue
	owned := hasOwner(current, owner.UID)

	if !labeled || !owned {
		return fmt.Errorf(
			"the ConfigMap %s does not have the label %s=true and the owner %s %s",
			req.Name,
			incidentv1alpha1.PreflightLabel,
			owner.Kind,
			owner.Name,
		)
	}

	ownerReference := metav1ac.OwnerReference().
		WithAPIVersion(owner.APIVersion).
		WithKind(owner.Kind).
		WithName(owner.Name).
		WithUID(owner.UID)

	configMapApply := corev1ac.ConfigMap(req.Name, req.Namespace).
		WithUID(current.UID).
		WithLabels(labels).
		WithOwnerReferences(ownerReference).
		WithData(data)

	err = r.client.Apply(ctx, configMapApply, client.FieldOwner(sharedtypes.PreflightController), client.ForceOwnership)
	if err != nil {
		return fmt.Errorf("failed to apply the gang ConfigMap: %w", err)
	}

	logger.V(2).Info("Applied the gang ConfigMap",
		"gangID", data[gang.DataKeyGangID],
		"expectedCount", data[gang.DataKeyExpectedCount])

	return nil
}

// hasOwner reports whether the ConfigMap has an owner reference with the UID.
func hasOwner(configMap *corev1.ConfigMap, uid types.UID) bool {
	for _, owner := range configMap.OwnerReferences {
		if owner.UID == uid {
			return true
		}
	}

	return false
}
