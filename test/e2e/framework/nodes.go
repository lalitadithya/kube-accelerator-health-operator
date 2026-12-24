package framework

import (
	"context"
	_ "embed"
	"fmt"
	"slices"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The fake nodes of KWOK, from kwok/node.yaml.
const (
	// KWOKLabel is the label that marks the KWOK nodes.
	KWOKLabel = "type"
	// KWOKLabelValue is the value of KWOKLabel on a KWOK node.
	KWOKLabelValue = "kwok"
	// KWOKTaintKey is the key of the taint that keeps the DaemonSets of the environment off the KWOK nodes.
	KWOKTaintKey = "kwok.x-k8s.io/node"
	// KWOKNodePrefix is the prefix of the names of the KWOK nodes.
	KWOKNodePrefix = "kwok-node-"

	// kwokNamespace is the namespace of the KWOK controller.
	kwokNamespace = "kube-system"
	// kwokController is the Deployment of the KWOK controller.
	kwokController = "kwok-controller"
)

// TestLabelPrefix is the prefix of the node labels of the tests. The cleanup of a node removes each label with it.
const TestLabelPrefix = "e2e.accelerator-health.node.x-k8s.io/"

// Pool selects the nodes of a test.
type Pool int

const (
	// KWOK selects the fake nodes of KWOK. Their pods do not run: KWOK sets their status.
	KWOK Pool = iota

	// Real selects the real worker nodes of the cluster. Their pods run.
	Real
)

// String returns the name of the pool.
func (p Pool) String() string {
	if p == Real {
		return "real"
	}

	return "KWOK"
}

// EnsureKWOKNodes creates the KWOK nodes 0 to count-1 that do not exist, and waits until each is Ready.
func (f *Framework) EnsureKWOKNodes(ctx context.Context, count int) error {
	names := make([]string, 0, count)

	for nodeNumber := range count {
		names = append(names, fmt.Sprintf("%s%d", KWOKNodePrefix, nodeNumber))
	}

	for _, name := range names {
		err := f.Client.Get(ctx, types.NamespacedName{Name: name}, &corev1.Node{})
		if apierrors.IsNotFound(err) {
			err = f.CreateKWOKNode(ctx, name)
		}

		if err != nil {
			return fmt.Errorf("failed to ensure the KWOK node %s: %w", name, err)
		}
	}

	for _, name := range names {
		if err := f.WaitForNodeReady(ctx, name); err != nil {
			return fmt.Errorf("failed to ensure the KWOK node %s: %w", name, err)
		}
	}

	return nil
}

// kwokNodeTemplate is the fake KWOK node of the development environment. NODE_NAME stands for the name of the node.
//
//go:embed kwok/node.yaml
var kwokNodeTemplate string

// KWOKNode returns a fake KWOK node with the name, from the template of the KWOK nodes, for a create.
func KWOKNode(name string) (*corev1.Node, error) {
	manifest := strings.ReplaceAll(kwokNodeTemplate, "NODE_NAME", name)

	node := &corev1.Node{}
	if err := yaml.Unmarshal([]byte(manifest), node); err != nil {
		return nil, fmt.Errorf("failed to read the template of the KWOK nodes: %w", err)
	}

	return node, nil
}

// CreateKWOKNode creates a fake KWOK node with the name, from the template of the KWOK nodes.
func (f *Framework) CreateKWOKNode(ctx context.Context, name string) error {
	node, err := KWOKNode(name)
	if err != nil {
		return fmt.Errorf("failed to create the KWOK node %s: %w", name, err)
	}

	if err := f.Client.Create(ctx, node, client.FieldOwner(FieldOwner)); err != nil {
		return fmt.Errorf("failed to create the KWOK node %s: %w", name, err)
	}

	return nil
}

// DeleteNode deletes the node, and waits until it is gone.
func (f *Framework) DeleteNode(ctx context.Context, name string) error {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := client.IgnoreNotFound(f.Client.Delete(ctx, node)); err != nil {
		return fmt.Errorf("failed to delete the node %s: %w", name, err)
	}

	if err := f.WaitForGone(ctx, node); err != nil {
		return fmt.Errorf("failed to delete the node %s: %w", name, err)
	}

	return nil
}

// Nodes returns the names of the nodes of the pool, in name order.
// NVSentinel: tests/helpers/kube.go: GetAllNodesNames
// NVSentinel: tests/helpers/kube.go: AllRealNodeNames
func (f *Framework) Nodes(ctx context.Context, pool Pool) ([]string, error) {
	selector := KWOKLabel + "=" + KWOKLabelValue
	if pool == Real {
		selector = KWOKLabel + "!=" + KWOKLabelValue + ",!node-role.kubernetes.io/control-plane"
	}

	nodes, err := f.Clientset.CoreV1().
		Nodes().
		List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("failed to list the %s nodes: %w", pool, err)
	}

	names := make([]string, 0, len(nodes.Items))
	for _, node := range nodes.Items {
		names = append(names, node.Name)
	}

	slices.Sort(names)

	return names, nil
}

// SelectNode returns a clean node of the pool, or fails the spec, and cleans the node after the spec.
// NVSentinel: tests/helpers/kube.go: SelectTestNodeFromUnusedPool
func (f *Framework) SelectNode(ctx context.Context, pool Pool) string {
	ginkgo.GinkgoHelper()

	return f.SelectNodes(ctx, pool, 1)[0]
}

// SelectNodes returns count clean nodes of the pool, as [Framework.SelectNode] returns one.
// NVSentinel: tests/helpers/kube.go: SelectTestNodeFromUnusedPool
func (f *Framework) SelectNodes(ctx context.Context, pool Pool, count int) []string {
	ginkgo.GinkgoHelper()

	names, err := f.Nodes(ctx, pool)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(names).NotTo(gomega.BeEmpty(), "the cluster has no %s node", pool)

	var selected, dirty []string

	for _, name := range names {
		if len(selected) == count {
			break
		}

		residue, err := f.NodeResidue(ctx, name)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		if residue != "" {
			dirty = append(dirty, name+": "+residue)
			continue
		}

		selected = append(selected, name)
	}

	if len(selected) < count {
		ginkgo.Fail(fmt.Sprintf(
			"The spec needs %d clean %s nodes, and %d are clean. An earlier test did not clean up:\n  %s",
			count,
			pool,
			len(selected),
			strings.Join(dirty, "\n  "),
		))
	}

	ginkgo.GinkgoWriter.Printf("Selected the %s nodes %v\n", pool, selected)

	for _, name := range selected {
		ginkgo.DeferCleanup(func(ctx context.Context) {
			gomega.Expect(f.CleanupNode(ctx, name)).To(gomega.Succeed())
		})
	}

	return selected
}

// NodeResidue describes what the earlier tests left on the node, or returns "" for a clean node.
// NVSentinel: tests/helpers/kube.go: hasQuarantineResidue
func (f *Framework) NodeResidue(ctx context.Context, name string) (string, error) {
	node := &corev1.Node{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, node); err != nil {
		return "", fmt.Errorf("failed to read the node %s: %w", name, err)
	}

	var residue []string

	if node.Spec.Unschedulable {
		residue = append(residue, "cordoned")
	}

	if !nodeReady(node) {
		residue = append(residue, "not Ready")
	}

	for key := range node.Labels {
		if strings.HasPrefix(key, TestLabelPrefix) {
			residue = append(residue, "label "+key)
		}
	}

	for _, taint := range node.Spec.Taints {
		if !baseTaint(taint) {
			residue = append(residue, "taint "+taint.Key)
		}
	}

	err := f.Client.Get(ctx, types.NamespacedName{Name: name}, &incidentv1alpha1.Incident{})
	if err == nil {
		residue = append(residue, "Incident")
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("failed to read the Incident %s: %w", name, err)
	}

	slices.Sort(residue)

	return strings.Join(residue, ", "), nil
}

// CleanupNode returns the node to its clean state: no Incident, no request, no cordon, no test label and no test taint.
// NVSentinel: tests/helpers/fault_quarantine.go: TeardownQuarantineTest
func (f *Framework) CleanupNode(ctx context.Context, name string) error {
	incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
	foreground := client.PropagationPolicy(metav1.DeletePropagationForeground)

	if err := f.DeleteAndWait(ctx, incident, foreground); err != nil {
		return fmt.Errorf("failed to clean the node %s: %w", name, err)
	}

	if err := f.deleteRequestsOfNode(ctx, name); err != nil {
		return fmt.Errorf("failed to clean the node %s: %w", name, err)
	}

	if err := f.cleanNodeObject(ctx, name); err != nil {
		return fmt.Errorf("failed to clean the node %s: %w", name, err)
	}

	return nil
}

// cleanNodeObject uncordons the node and removes the test labels and taints, or creates a KWOK node that is gone again.
func (f *Framework) cleanNodeObject(ctx context.Context, name string) error {
	err := f.Client.Get(ctx, types.NamespacedName{Name: name}, &corev1.Node{})
	if apierrors.IsNotFound(err) && strings.HasPrefix(name, KWOKNodePrefix) {
		if err := f.CreateKWOKNode(ctx, name); err != nil {
			return fmt.Errorf("failed to restore the KWOK node %s: %w", name, err)
		}

		if err := f.WaitForNodeReady(ctx, name); err != nil {
			return fmt.Errorf("failed to restore the KWOK node %s: %w", name, err)
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to read the node %s: %w", name, err)
	}

	err = f.UpdateNode(ctx, name, func(node *corev1.Node) {
		node.Spec.Unschedulable = false
		node.Spec.Taints = baseTaints(node.Spec.Taints)

		for key := range node.Labels {
			if strings.HasPrefix(key, TestLabelPrefix) {
				delete(node.Labels, key)
			}
		}
	})
	if err != nil {
		return fmt.Errorf("failed to restore the node %s: %w", name, err)
	}

	return nil
}

// UpdateNode reads the node, changes it with mutate, and writes it. It reads again and retries after a conflict.
func (f *Framework) UpdateNode(ctx context.Context, name string, mutate func(*corev1.Node)) error {
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node := &corev1.Node{}
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, node); err != nil {
			return err
		}

		mutate(node)

		return f.Client.Update(ctx, node)
	})
	if err != nil {
		return fmt.Errorf("failed to update the node %s: %w", name, err)
	}

	return nil
}

// SetNodeLabels sets the labels on the node.
// NVSentinel: tests/helpers/kube.go: SetNodeLabel
func (f *Framework) SetNodeLabels(ctx context.Context, name string, labels map[string]string) error {
	err := f.UpdateNode(ctx, name, func(node *corev1.Node) {
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}

		for key, value := range labels {
			node.Labels[key] = value
		}
	})
	if err != nil {
		return fmt.Errorf("failed to label the node %s: %w", name, err)
	}

	return nil
}

// Cordon sets spec.unschedulable of the node.
// NVSentinel: tests/helpers/kube.go: SetNodeCordon
func (f *Framework) Cordon(ctx context.Context, name string, cordoned bool) error {
	err := f.UpdateNode(ctx, name, func(node *corev1.Node) {
		node.Spec.Unschedulable = cordoned
	})
	if err != nil {
		return fmt.Errorf("failed to set the cordon of the node %s: %w", name, err)
	}

	return nil
}

// GetNode reads the node.
// NVSentinel: tests/helpers/kube.go: GetNodeByName
func (f *Framework) GetNode(ctx context.Context, name string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, node); err != nil {
		return nil, fmt.Errorf("failed to read the node %s: %w", name, err)
	}

	return node, nil
}

// deleteRequestsOfNode deletes the requests of the node that are left after its Incident is gone.
func (f *Framework) deleteRequestsOfNode(ctx context.Context, name string) error {
	remediationRequests, err := f.RemediationRequestsOfIncident(ctx, name)
	if err != nil {
		return fmt.Errorf("failed to find the RemediationRequests of the node %s: %w", name, err)
	}

	validationRequests, err := f.ValidationRequestsOfNode(ctx, name)
	if err != nil {
		return fmt.Errorf("failed to find the ValidationRequests of the node %s: %w", name, err)
	}

	drainRequests := &incidentv1alpha1.DrainRequestList{}
	if err := f.Client.List(ctx, drainRequests); err != nil {
		return fmt.Errorf("failed to list the DrainRequests: %w", err)
	}

	var requests []client.Object

	for _, remediationRequest := range remediationRequests {
		requests = append(requests, &remediationRequest)
	}

	for _, validationRequest := range validationRequests {
		requests = append(requests, &validationRequest)
	}

	for _, drainRequest := range drainRequests.Items {
		if drainRequest.Spec.NodeName == name {
			requests = append(requests, &drainRequest)
		}
	}

	for _, request := range requests {
		if err := client.IgnoreNotFound(f.Client.Delete(ctx, request)); err != nil {
			return fmt.Errorf("failed to delete the %T %s: %w", request, request.GetName(), err)
		}
	}

	return nil
}

// WaitForNodeReady waits until the condition Ready of the node is True.
func (f *Framework) WaitForNodeReady(ctx context.Context, name string) error {
	return poll(
		ctx,
		func(ctx context.Context) (bool, error) {
			node, err := f.GetNode(ctx, name)
			if apierrors.IsNotFound(err) {
				return false, nil
			}

			return err == nil && nodeReady(node), err
		},
		"wait until the node %s is Ready",
		name,
	)
}

// WaitForGone waits until the object is gone. It reads the object into obj.
func (f *Framework) WaitForGone(ctx context.Context, obj client.Object) error {
	return poll(
		ctx,
		func(ctx context.Context) (bool, error) {
			err := f.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj)
			if apierrors.IsNotFound(err) {
				return true, nil
			}

			return false, err
		},
		"wait until the %T %s is gone",
		obj,
		obj.GetName(),
	)
}

// DeleteAndWait deletes the object when it exists, and waits until it is gone.
func (f *Framework) DeleteAndWait(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if err := client.IgnoreNotFound(f.Client.Delete(ctx, obj, opts...)); err != nil {
		return fmt.Errorf("failed to delete the %T %s: %w", obj, obj.GetName(), err)
	}

	if err := f.WaitForGone(ctx, obj); err != nil {
		return fmt.Errorf("failed to delete the %T %s: %w", obj, obj.GetName(), err)
	}

	return nil
}

// poll calls done each [Interval] until it returns true or an error, for [Timeout] at most; format names the action.
func poll(ctx context.Context, done wait.ConditionWithContextFunc, format string, args ...any) error {
	if err := wait.PollUntilContextTimeout(ctx, Interval, Timeout, true, done); err != nil {
		return fmt.Errorf("failed to "+format+": %w", append(args, err)...)
	}

	return nil
}

// baseTaints returns the taints that belong to KWOK or to Kubernetes, with no taint of a test.
func baseTaints(taints []corev1.Taint) []corev1.Taint {
	var kept []corev1.Taint

	for _, taint := range taints {
		if baseTaint(taint) {
			kept = append(kept, taint)
		}
	}

	return kept
}

// baseTaint reports whether the taint belongs to KWOK or to Kubernetes, and not to a test.
func baseTaint(taint corev1.Taint) bool {
	return taint.Key == KWOKTaintKey || strings.HasPrefix(taint.Key, "node.kubernetes.io/") ||
		strings.HasPrefix(taint.Key, "node-role.kubernetes.io/")
}

// nodeReady reports whether the condition Ready of the node is True.
func nodeReady(node *corev1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}

	return false
}
