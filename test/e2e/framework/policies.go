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
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The label of the policies of the tests.
const (
	// PolicyLabel marks the policies of the tests, which [Framework.DeleteTestPolicies] deletes.
	PolicyLabel = TestLabelPrefix + "policy"
	// PolicyLabelValue is the value of PolicyLabel.
	PolicyLabelValue = "true"
)

// restartAnnotation is the annotation of the pod template that a restart changes, as kubectl rollout restart does.
const restartAnnotation = "kubectl.kubernetes.io/restartedAt"

// UsePolicies applies the policies for the spec, and restarts the controllers and the apiserver that read them.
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

// ApplyPolicies creates or updates the policies with server-side apply, with the label [PolicyLabel] and no status.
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

// Policies returns the policies in the cluster as kind/name: the policies of the tests, or the other policies.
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

// DeleteTestPolicies deletes each policy with the label [PolicyLabel], also a policy of an earlier run.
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

// RestartControllers restarts the Deployments of the controllers and of the apiserver in names, and waits for them.
// NVSentinel: tests/helpers/kube.go: RestartDeployment
func (f *Framework) RestartControllers(ctx context.Context, names ...string) error {
	now := time.Now().Format(time.RFC3339Nano)

	var deployments []string

	for _, name := range names {
		deployment := ControllerManager
		if name == APIServer {
			deployment = APIServer
		}

		if !slices.Contains(deployments, deployment) {
			deployments = append(deployments, deployment)
		}
	}

	for _, name := range deployments {
		patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{%q:%q}}}}}`, restartAnnotation, now)

		_, err := f.Clientset.AppsV1().Deployments(Namespace).Patch(ctx, name, types.StrategicMergePatchType,
			[]byte(patch), metav1.PatchOptions{FieldManager: FieldOwner})
		if err != nil {
			return fmt.Errorf("restart the Deployment %s: %w", name, err)
		}
	}

	return f.waitForRestart(ctx, deployments...)
}

// waitForRestart waits for each rollout, a leader of the controller-manager, and in the MongoDB mode the APIService.
func (f *Framework) waitForRestart(ctx context.Context, deployments ...string) error {
	for _, name := range deployments {
		if err := f.WaitForRollout(ctx, name); err != nil {
			return err
		}

		if name == ControllerManager {
			if err := f.WaitForLeader(ctx, name); err != nil {
				return err
			}

			continue
		}

		if f.IncidentsFromAPIServer {
			if err := f.WaitForAPIService(ctx); err != nil {
				return err
			}
		}
	}

	return nil
}

// StopController restarts the controller-manager with the controller name off, and waits until a new pod leads.
func (f *Framework) StopController(ctx context.Context, name string) error {
	return f.setControllers(ctx, func(controllers []string) []string {
		return append(slices.DeleteFunc(controllers, func(c string) bool { return c == name || c == "-"+name }),
			"-"+name)
	})
}

// StartController restarts the controller-manager with --controllers that turns the controller name on again.
func (f *Framework) StartController(ctx context.Context, name string) error {
	return f.setControllers(ctx, func(controllers []string) []string {
		controllers = slices.DeleteFunc(controllers, func(c string) bool { return c == "-"+name })
		if !slices.Contains(controllers, "*") && !slices.Contains(controllers, name) {
			controllers = append(controllers, name)
		}

		return controllers
	})
}

// controllersFlag is the flag of the controller-manager with the controllers to run.
const controllersFlag = "--controllers="

// setControllers changes --controllers of the controller-manager with change, and waits until a new pod leads.
func (f *Framework) setControllers(ctx context.Context, change func([]string) []string) error {
	deployments := f.Clientset.AppsV1().Deployments(Namespace)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		deployment, err := deployments.Get(ctx, ControllerManager, getOptions)
		if err != nil {
			return err
		}

		container := &deployment.Spec.Template.Spec.Containers[0]

		index := slices.IndexFunc(container.Args, func(arg string) bool {
			return strings.HasPrefix(arg, controllersFlag)
		})
		if index < 0 {
			return fmt.Errorf("the Deployment %s has no flag %s", ControllerManager, controllersFlag)
		}

		controllers := change(strings.Split(strings.TrimPrefix(container.Args[index], controllersFlag), ","))
		container.Args[index] = controllersFlag + strings.Join(controllers, ",")

		_, err = deployments.Update(ctx, deployment, metav1.UpdateOptions{FieldManager: FieldOwner})

		return err
	})
	if err != nil {
		return fmt.Errorf("set the flag %s of the Deployment %s: %w", controllersFlag, ControllerManager, err)
	}

	return f.waitForRestart(ctx, ControllerManager)
}

// WaitForLeader waits until a ready pod of the Deployment holds the leader Lease of the Deployment and renewed it once.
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

// renewedHolder returns the pod that holds the Lease, or "" when the holder did not renew the Lease since it got it.
func renewedHolder(lease *coordinationv1.Lease) string {
	spec := lease.Spec
	if spec.HolderIdentity == nil || spec.AcquireTime == nil || spec.RenewTime == nil ||
		!spec.RenewTime.After(spec.AcquireTime.Time) {
		return ""
	}

	podName, _, _ := strings.Cut(*spec.HolderIdentity, "_")

	return podName
}

// deploymentPods returns the list options that select the pods of the Deployment.
func (f *Framework) deploymentPods(ctx context.Context, name string) (metav1.ListOptions, error) {
	deployment, err := f.Clientset.AppsV1().Deployments(Namespace).Get(ctx, name, getOptions)
	if err != nil {
		return metav1.ListOptions{}, fmt.Errorf("read the Deployment %s: %w", name, err)
	}

	return metav1.ListOptions{LabelSelector: metav1.FormatLabelSelector(deployment.Spec.Selector)}, nil
}

// WaitForRollout waits until the Deployment runs only ready pods of its latest template.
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
