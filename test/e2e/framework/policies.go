package framework

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// PolicyLabel marks the policies of the tests, with the value [PolicyLabelValue]. [Framework.DeleteTestPolicies]
// deletes each policy with it.
const (
	PolicyLabel      = TestLabelPrefix + "policy"
	PolicyLabelValue = "true"
)

// restartAnnotation is the annotation of the pod template that a restart changes, as kubectl rollout restart does.
const restartAnnotation = "kubectl.kubernetes.io/restartedAt"

// UsePolicies applies the policies and restarts the controllers, which read the policies only when they start. This
// is the change of a ConfigMap and the restart of a Deployment in the tests of NVSentinel. After the spec, or after
// the container of an Ordered container, DeferCleanup deletes the policies. The next [Framework.UsePolicies]
// restarts the controllers again.
//
// Each pipeline controller reads all the PipelinePolicies, but only the section of its own stage. Thus a spec
// restarts only the controllers of the sections that it needs. A controller that does not restart keeps the rules of
// its last start. The sections of the other stages do not change what it does.
//
// The apiserver also reads the PipelinePolicies when it starts: its safeguards drop an incident that no rule can
// select. Thus UsePolicies also restarts the apiserver when the policies have a PipelinePolicy.
func (f *Framework) UsePolicies(ctx context.Context, controllers []string, policies ...client.Object) {
	ginkgo.GinkgoHelper()

	gomega.Expect(f.ApplyPolicies(ctx, policies...)).To(gomega.Succeed())

	ginkgo.DeferCleanup(func(ctx context.Context) {
		gomega.Expect(f.DeletePolicies(ctx, policies...)).To(gomega.Succeed())
	})

	if slices.ContainsFunc(policies, func(policy client.Object) bool {
		_, ok := policy.(*v1alpha1.PipelinePolicy)

		return ok
	}) && !slices.Contains(controllers, APIServer) {
		controllers = append(slices.Clone(controllers), APIServer)
	}

	gomega.Expect(f.RestartControllers(ctx, controllers...)).To(gomega.Succeed())
}

// ApplyPolicies creates or updates the policies with server-side apply, and adds the label [PolicyLabel]. A policy is
// any object of the API types of this repository, such as a PipelinePolicy or a ValidationTest. The status of a policy
// is not applied.
func (f *Framework) ApplyPolicies(ctx context.Context, policies ...client.Object) error {
	for _, policy := range policies {
		gvk, err := f.Client.GroupVersionKindFor(policy)
		if err != nil {
			return fmt.Errorf("find the kind of the policy %s: %w", policy.GetName(), err)
		}

		content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(policy)
		if err != nil {
			return fmt.Errorf("convert the %s %s: %w", gvk.Kind, policy.GetName(), err)
		}

		obj := &unstructured.Unstructured{Object: map[string]any{"spec": content["spec"]}}
		obj.SetGroupVersionKind(gvk)
		obj.SetName(policy.GetName())

		labels := maps.Clone(policy.GetLabels())
		if labels == nil {
			labels = map[string]string{}
		}

		labels[PolicyLabel] = PolicyLabelValue
		obj.SetLabels(labels)
		obj.SetAnnotations(policy.GetAnnotations())

		err = f.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner(FieldOwner),
			client.ForceOwnership)
		if err != nil {
			return fmt.Errorf("apply the %s %s: %w", gvk.Kind, policy.GetName(), err)
		}
	}

	return nil
}

// DeletePolicies deletes the policies, and waits until they are gone.
func (f *Framework) DeletePolicies(ctx context.Context, policies ...client.Object) error {
	for _, policy := range policies {
		if err := client.IgnoreNotFound(f.Client.Delete(ctx, policy)); err != nil {
			return fmt.Errorf("delete the policy %s: %w", policy.GetName(), err)
		}
	}

	for _, policy := range policies {
		if err := f.WaitForGone(ctx, policy); err != nil {
			return err
		}
	}

	return nil
}

// Policies returns the policies in the cluster, as kind/name. The policies of the tests have the label
// [PolicyLabel].
func (f *Framework) Policies(ctx context.Context, tests bool) ([]string, error) {
	lists := []client.ObjectList{
		&v1alpha1.PipelinePolicyList{}, &v1alpha1.ValidationTestList{}, &v1alpha1.LifecyclePolicyList{},
	}

	var found []string

	for _, list := range lists {
		if err := f.Client.List(ctx, list); err != nil {
			return nil, fmt.Errorf("list the policies: %w", err)
		}

		items, err := meta.ExtractList(list)
		if err != nil {
			return nil, fmt.Errorf("read the list of policies: %w", err)
		}

		for _, obj := range items {
			item, err := meta.Accessor(obj)
			if err != nil {
				return nil, fmt.Errorf("read a policy: %w", err)
			}

			if (item.GetLabels()[PolicyLabel] == PolicyLabelValue) == tests {
				kind := strings.TrimSuffix(fmt.Sprintf("%T", list), "List")
				found = append(found, strings.TrimPrefix(kind, "*v1alpha1.")+"/"+item.GetName())
			}
		}
	}

	return found, nil
}

// DeleteTestPolicies deletes each policy with the label [PolicyLabel], for example after an earlier run that stopped
// before its cleanup.
func (f *Framework) DeleteTestPolicies(ctx context.Context) error {
	selector := client.MatchingLabels{PolicyLabel: PolicyLabelValue}

	for _, obj := range []client.Object{
		&v1alpha1.PipelinePolicy{}, &v1alpha1.ValidationTest{}, &v1alpha1.LifecyclePolicy{},
	} {
		if err := f.Client.DeleteAllOf(ctx, obj, selector); err != nil {
			return fmt.Errorf("delete the policies of the tests: %w", err)
		}
	}

	return nil
}

// RestartControllers restarts the Deployments, as kubectl rollout restart does. It waits until each rollout ends, and
// a new pod leads: [Framework.WaitForLeader]. The apiserver has no leader: in the MongoDB mode, it waits until the
// kube-apiserver reaches the apiserver again.
// NVSentinel: tests/helpers/kube.go: RestartDeployment
func (f *Framework) RestartControllers(ctx context.Context, names ...string) error {
	now := time.Now().Format(time.RFC3339Nano)

	for _, name := range names {
		patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{%q:%q}}}}}`, restartAnnotation, now)

		_, err := f.Clientset.AppsV1().Deployments(Namespace).Patch(ctx, name, types.StrategicMergePatchType,
			[]byte(patch), metav1.PatchOptions{FieldManager: FieldOwner})
		if err != nil {
			return fmt.Errorf("restart the Deployment %s: %w", name, err)
		}
	}

	for _, name := range names {
		if err := f.WaitForRollout(ctx, name); err != nil {
			return err
		}

		if name == APIServer {
			if f.IncidentsFromAPIServer {
				if err := f.WaitForAPIService(ctx); err != nil {
					return err
				}
			}

			continue
		}

		if err := f.WaitForLeader(ctx, name); err != nil {
			return err
		}
	}

	return nil
}

// ScaleController sets the replicas of the Deployment of a controller, and returns
// the replicas before the change. For 0 replicas, it waits until the Deployment has no pod, so that no pass of the
// controller runs after it returns. Else it waits until the rollout ends and a pod leads. After the change, it
// returns the earlier replicas also with an error, so that the caller can restore them.
// NVSentinel: tests/helpers/kube.go: ScaleDeployment
func (f *Framework) ScaleController(ctx context.Context, name string, replicas int32) (int32, error) {
	deployments := f.Clientset.AppsV1().Deployments(Namespace)

	scale, err := deployments.GetScale(ctx, name, getOptions)
	if err != nil {
		return 0, fmt.Errorf("read the scale of the Deployment %s: %w", name, err)
	}

	previous := scale.Spec.Replicas
	scale.Spec.Replicas = replicas

	if _, err := deployments.UpdateScale(ctx, name, scale, metav1.UpdateOptions{FieldManager: FieldOwner}); err != nil {
		return previous, fmt.Errorf("scale the Deployment %s to %d: %w", name, replicas, err)
	}

	if replicas > 0 {
		if err := f.WaitForRollout(ctx, name); err != nil {
			return previous, err
		}

		return previous, f.WaitForLeader(ctx, name)
	}

	pods, err := f.deploymentPods(ctx, name)
	if err != nil {
		return previous, err
	}

	return previous, f.poll(ctx, Timeout, func() (bool, error) {
		list, err := f.Clientset.CoreV1().Pods(Namespace).List(ctx, pods)

		return err == nil && len(list.Items) == 0, err
	}, "the Deployment %s still has pods", name)
}

// WaitForLeader waits until a ready pod of the Deployment holds the leader Lease of the Deployment, and renewed the
// Lease once. The leader starts its controllers between the two writes of the Lease. A check that something does not
// occur after a restart needs this wait, because the check cannot see the start of the controller.
func (f *Framework) WaitForLeader(ctx context.Context, name string) error {
	pods, err := f.deploymentPods(ctx, name)
	if err != nil {
		return err
	}

	return f.poll(ctx, Timeout, func() (bool, error) {
		lease, err := f.Clientset.CoordinationV1().Leases(Namespace).Get(ctx, name, getOptions)
		if apierrors.IsNotFound(err) {
			return false, nil
		}

		if err != nil {
			return false, err
		}

		holder := renewedHolder(lease)
		if holder == "" {
			return false, nil
		}

		list, err := f.Clientset.CoreV1().Pods(Namespace).List(ctx, pods)
		if err != nil {
			return false, err
		}

		return slices.ContainsFunc(list.Items, func(pod corev1.Pod) bool {
			return pod.Name == holder && pod.DeletionTimestamp == nil && podReady(&pod)
		}), nil
	}, "no ready pod of the Deployment %s leads", name)
}

// renewedHolder returns the pod that holds the Lease, or "" when the holder did not renew the Lease since it acquired
// it.
func renewedHolder(lease *coordinationv1.Lease) string {
	spec := lease.Spec
	if spec.HolderIdentity == nil || spec.AcquireTime == nil || spec.RenewTime == nil ||
		!spec.RenewTime.After(spec.AcquireTime.Time) {
		return ""
	}

	// The holder identity of controller-runtime is the name of the pod, an underscore, and a UUID.
	holder, _, _ := strings.Cut(*spec.HolderIdentity, "_")

	return holder
}

// deploymentPods returns the list options that select the pods of the Deployment.
func (f *Framework) deploymentPods(ctx context.Context, name string) (metav1.ListOptions, error) {
	deployment, err := f.Clientset.AppsV1().Deployments(Namespace).Get(ctx, name, getOptions)
	if err != nil {
		return metav1.ListOptions{}, fmt.Errorf("read the Deployment %s: %w", name, err)
	}

	return metav1.ListOptions{LabelSelector: metav1.FormatLabelSelector(deployment.Spec.Selector)}, nil
}

// WaitForRollout waits until the Deployment runs only ready pods of its latest template, as kubectl rollout status
// does.
// NVSentinel: tests/helpers/kube.go: WaitForDeploymentRollout
func (f *Framework) WaitForRollout(ctx context.Context, name string) error {
	return f.poll(ctx, Timeout, func() (bool, error) {
		deployment, err := f.Clientset.AppsV1().Deployments(Namespace).Get(ctx, name, getOptions)
		if err != nil {
			return false, err
		}

		return rolledOut(deployment), nil
	}, "the rollout of the Deployment %s did not end", name)
}

// rolledOut reports whether each replica of the Deployment is updated, available, and of the latest generation.
// NVSentinel: tests/helpers/kube.go: checkDeploymentReplicaStatus
func rolledOut(deployment *appsv1.Deployment) bool {
	replicas := int32(1)
	if deployment.Spec.Replicas != nil {
		replicas = *deployment.Spec.Replicas
	}

	s := deployment.Status

	return s.ObservedGeneration >= deployment.Generation && s.UpdatedReplicas == replicas && s.Replicas == replicas &&
		s.AvailableReplicas == replicas
}
