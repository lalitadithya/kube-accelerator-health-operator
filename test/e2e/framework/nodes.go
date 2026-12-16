package framework

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The fake nodes of KWOK, from kwok/node.yaml. As in NVSentinel, the label type=kwok marks them. KWOK manages each
// node with the annotation. The taint keeps the DaemonSets of the environment off the nodes, and the pods of
// [Framework.CreatePods] tolerate it.
const (
	KWOKLabel      = "type"
	KWOKLabelValue = "kwok"
	KWOKAnnotation = "kwok.x-k8s.io/node"
	KWOKTaintKey   = "kwok.x-k8s.io/node"
	KWOKNodePrefix = "kwok-node-"

	kwokNamespace  = "kube-system"
	kwokController = "kwok-controller"
)

// TestLabelPrefix is the prefix of the node labels of the tests. The cleanup of a node removes each label with it.
const TestLabelPrefix = "e2e.accelerator-health.node.x-k8s.io/"

// cleanupWait is the longest wait of a cleanup for the release of a quarantine, before it ends the quarantine itself.
const cleanupWait = 2 * time.Minute

// Pool selects the nodes of a test.
type Pool int

const (
	// KWOK selects the fake nodes of KWOK. Their pods do not run: KWOK sets their status.
	KWOK Pool = iota

	// Real selects the worker nodes of kind. Their pods run.
	Real
)

// String returns the name of the pool.
func (p Pool) String() string {
	if p == Real {
		return "real"
	}

	return "KWOK"
}

// EnsureKWOKNodes creates the fake nodes kwok-node-0 to kwok-node-<count-1> that do not exist, and waits until KWOK
// reports each node Ready. It returns the names of the nodes.
func (f *Framework) EnsureKWOKNodes(ctx context.Context, count int) ([]string, error) {
	names := make([]string, 0, count)

	for i := range count {
		name := fmt.Sprintf("%s%d", KWOKNodePrefix, i)
		names = append(names, name)

		err := f.Client.Get(ctx, types.NamespacedName{Name: name}, &corev1.Node{})
		if apierrors.IsNotFound(err) {
			err = f.CreateKWOKNode(ctx, name, nil)
		}

		if err != nil {
			return nil, err
		}
	}

	for _, name := range names {
		if err := f.WaitForNodeReady(ctx, name); err != nil {
			return nil, err
		}
	}

	return names, nil
}

// kwokNodeTemplate is the fake node of KWOK that Tilt creates with E2E=1. NODE_NAME stands for the name of the node.
//
//go:embed kwok/node.yaml
var kwokNodeTemplate string

// CreateKWOKNode creates a fake node from the template of the KWOK nodes of Tilt. mutate, when it is not nil, changes
// the node before its creation: for example, a new node can join the cluster cordoned, or with more labels. KWOK
// reports the node Ready.
func (f *Framework) CreateKWOKNode(ctx context.Context, name string, mutate func(*corev1.Node)) error {
	node := &corev1.Node{}
	if err := yaml.Unmarshal([]byte(strings.ReplaceAll(kwokNodeTemplate, "NODE_NAME", name)), node); err != nil {
		return fmt.Errorf("read the template of the KWOK nodes: %w", err)
	}

	if mutate != nil {
		mutate(node)
	}

	if err := f.Client.Create(ctx, node, client.FieldOwner(FieldOwner)); err != nil {
		return fmt.Errorf("create the KWOK node %s: %w", name, err)
	}

	return nil
}

// DeleteNode deletes the node, and waits until it is gone.
func (f *Framework) DeleteNode(ctx context.Context, name string) error {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := client.IgnoreNotFound(f.Client.Delete(ctx, node)); err != nil {
		return fmt.Errorf("delete the node %s: %w", name, err)
	}

	return f.WaitForGone(ctx, node)
}

// Nodes returns the names of the nodes of the pool, in name order. For the pool [Real], these are the worker nodes of
// kind: the nodes that are not KWOK nodes and not control plane nodes.
func (f *Framework) Nodes(ctx context.Context, pool Pool) ([]string, error) {
	selector := KWOKLabel + "=" + KWOKLabelValue
	if pool == Real {
		selector = KWOKLabel + "!=" + KWOKLabelValue + ",!node-role.kubernetes.io/control-plane"
	}

	nodes, err := f.Clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("list the %s nodes: %w", pool, err)
	}

	names := make([]string, 0, len(nodes.Items))
	for _, node := range nodes.Items {
		names = append(names, node.Name)
	}

	slices.Sort(names)

	return names, nil
}

// SelectNode returns a clean node of the pool: [Framework.NodeResidue] finds nothing on it. It fails the spec when no
// node is clean, as SelectTestNodeFromUnusedPool of NVSentinel: an earlier test did not clean up its node.
// DeferCleanup cleans the node with [Framework.CleanupNode] after the spec, or after the container of an Ordered
// container.
func (f *Framework) SelectNode(ctx context.Context, pool Pool) string {
	ginkgo.GinkgoHelper()

	return f.SelectNodes(ctx, pool, 1)[0]
}

// SelectNodes returns count clean nodes of the pool, as [Framework.SelectNode] returns one.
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
		ginkgo.Fail(fmt.Sprintf("The spec needs %d clean %s nodes, and %d are clean. An earlier test did not clean "+
			"up:\n  %s", count, pool, len(selected), strings.Join(dirty, "\n  ")))
	}

	ginkgo.GinkgoWriter.Printf("Selected the %s nodes %v\n", pool, selected)

	for _, name := range selected {
		ginkgo.DeferCleanup(func(ctx context.Context) {
			gomega.Expect(f.CleanupNode(ctx, name)).To(gomega.Succeed())
		})
	}

	return selected
}

// NodeResidue describes what the earlier tests left on the node, or returns "" for a clean node. A clean node is
// schedulable and Ready, and it has no Incident. It has no label with [TestLabelPrefix]. Its taints are only the taints
// of KWOK and of Kubernetes.
func (f *Framework) NodeResidue(ctx context.Context, name string) (string, error) {
	node := &corev1.Node{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, node); err != nil {
		return "", fmt.Errorf("read the node %s: %w", name, err)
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

	err := f.Client.Get(ctx, types.NamespacedName{Name: name}, &v1alpha1.Incident{})
	if err == nil {
		residue = append(residue, "Incident")
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("read the Incident %s: %w", name, err)
	}

	slices.Sort(residue)

	return strings.Join(residue, ", "), nil
}

// CleanupNode returns the node to its clean state, as TeardownQuarantineTest of NVSentinel. It reports the end of
// each open failure, and waits until the quarantine releases the node. Then it deletes the Incident. A quarantine that
// still holds keeps the Incident with its finalizer, so the cleanup removes it: only a test does that. Then it deletes
// the requests of the node that are left. At the end it uncordons the node, and removes the test labels and the taints
// of the tests: with no Incident, nothing applies the quarantine again. A KWOK node that is gone is created again.
func (f *Framework) CleanupNode(ctx context.Context, name string) error {
	if err := f.ResolveNode(ctx, name); err != nil {
		return fmt.Errorf("resolve the failures of the node %s: %w", name, err)
	}

	released := f.waitForRelease(ctx, name)

	// The foreground deletion makes the garbage collector delete the RemediationRequests and the ValidationRequests
	// of the Incident. The Incident does not wait for them, so the cleanup deletes the requests that are left.
	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}

	err := f.Client.Delete(ctx, incident, client.PropagationPolicy(metav1.DeletePropagationForeground))
	if err := client.IgnoreNotFound(err); err != nil {
		return fmt.Errorf("delete the Incident %s: %w", name, err)
	}

	// The finalizer goes after the deletion: the quarantine stage cannot add it again to an Incident with a deletion
	// timestamp.
	if !released {
		if err := f.removeQuarantineFinalizer(ctx, name); err != nil {
			return err
		}
	}

	if err := f.WaitForGone(ctx, incident); err != nil {
		return err
	}

	if err := f.deleteRequestsOfNode(ctx, name); err != nil {
		return err
	}

	return f.cleanNodeObject(ctx, name)
}

// removeQuarantineFinalizer removes the finalizer of the quarantine stage from the Incident of the node. Then the
// deletion of the Incident ends while its quarantine holds.
func (f *Framework) removeQuarantineFinalizer(ctx context.Context, name string) error {
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		incident, err := f.GetIncident(ctx, name)
		if err != nil {
			return err
		}

		if !controllerutil.RemoveFinalizer(incident, v1alpha1.QuarantineFinalizer) {
			return nil
		}

		return f.Client.Update(ctx, incident)
	})
	if err := client.IgnoreNotFound(err); err != nil {
		return fmt.Errorf("remove the finalizer of the quarantine from the Incident %s: %w", name, err)
	}

	return nil
}

// cleanNodeObject uncordons the node, and removes the test labels and the taints of the tests. It creates a KWOK node
// that is gone again.
func (f *Framework) cleanNodeObject(ctx context.Context, name string) error {
	err := f.Client.Get(ctx, types.NamespacedName{Name: name}, &corev1.Node{})
	if apierrors.IsNotFound(err) && strings.HasPrefix(name, KWOKNodePrefix) {
		if err := f.CreateKWOKNode(ctx, name, nil); err != nil {
			return err
		}

		return f.WaitForNodeReady(ctx, name)
	}

	if err != nil {
		return fmt.Errorf("read the node %s: %w", name, err)
	}

	return f.UpdateNode(ctx, name, func(node *corev1.Node) {
		node.Spec.Unschedulable = false
		node.Spec.Taints = slices.DeleteFunc(node.Spec.Taints, func(taint corev1.Taint) bool { return !baseTaint(taint) })

		for key := range node.Labels {
			if strings.HasPrefix(key, TestLabelPrefix) {
				delete(node.Labels, key)
			}
		}
	})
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
		return fmt.Errorf("update the node %s: %w", name, err)
	}

	return nil
}

// SetNodeLabels sets the labels on the node.
func (f *Framework) SetNodeLabels(ctx context.Context, name string, labels map[string]string) error {
	return f.UpdateNode(ctx, name, func(node *corev1.Node) {
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}

		for key, value := range labels {
			node.Labels[key] = value
		}
	})
}

// Cordon sets spec.unschedulable of the node.
func (f *Framework) Cordon(ctx context.Context, name string, cordoned bool) error {
	return f.UpdateNode(ctx, name, func(node *corev1.Node) { node.Spec.Unschedulable = cordoned })
}

// GetNode reads the node.
func (f *Framework) GetNode(ctx context.Context, name string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, node); err != nil {
		return nil, err
	}

	return node, nil
}

// waitForRelease waits until no quarantine holds the node, for at most [cleanupWait], and reports whether the
// quarantine ended. A quarantine can wait for a validation that does not end. The hold of a node that failed its
// validation does not end at all, so the wait stops at once.
func (f *Framework) waitForRelease(ctx context.Context, name string) bool {
	deadline := time.Now().Add(cleanupWait)

	for time.Now().Before(deadline) {
		incident, err := f.GetIncident(ctx, name)
		if err != nil || !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
			return true
		}

		if v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) == v1alpha1.ReasonFailed {
			ginkgo.GinkgoWriter.Printf("The node %s failed its validation: its quarantine holds\n", name)

			return false
		}

		time.Sleep(Interval)
	}

	ginkgo.GinkgoWriter.Printf("The quarantine of the node %s did not end in %s\n", name, cleanupWait)

	return false
}

// deleteRequestsOfNode deletes the requests of the node that are left after its Incident is gone (see requestsOfNode).
func (f *Framework) deleteRequestsOfNode(ctx context.Context, name string) error {
	requests, err := f.requestsOfNode(ctx, name)
	if err != nil {
		return err
	}

	for _, request := range requests {
		if err := client.IgnoreNotFound(f.Client.Delete(ctx, request)); err != nil {
			return fmt.Errorf("delete the %T %s: %w", request, request.GetName(), err)
		}
	}

	return nil
}

// requestsOfNode returns the requests of the node: the RemediationRequests that its Incident controls or controlled,
// and the ValidationRequests and the DrainRequests of the node.
func (f *Framework) requestsOfNode(ctx context.Context, name string) ([]client.Object, error) {
	var requests []client.Object

	remediations, err := f.RemediationRequestsOfIncident(ctx, name)
	if err != nil {
		return nil, err
	}

	for i := range remediations {
		requests = append(requests, &remediations[i])
	}

	validations, err := f.ValidationRequestsOfNode(ctx, name)
	if err != nil {
		return nil, err
	}

	for i := range validations {
		requests = append(requests, &validations[i])
	}

	drains := &v1alpha1.DrainRequestList{}
	if err := f.Client.List(ctx, drains); err != nil {
		return nil, fmt.Errorf("list the DrainRequests: %w", err)
	}

	for i := range drains.Items {
		if drains.Items[i].Spec.NodeName == name {
			requests = append(requests, &drains.Items[i])
		}
	}

	return requests, nil
}

// WaitForNodeReady waits until the condition Ready of the node is True.
func (f *Framework) WaitForNodeReady(ctx context.Context, name string) error {
	return f.poll(ctx, Timeout, func() (bool, error) {
		node, err := f.GetNode(ctx, name)
		if apierrors.IsNotFound(err) {
			return false, nil
		}

		return err == nil && nodeReady(node), err
	}, "the node %s is not Ready", name)
}

// WaitForGone waits until the object is gone. It reads the object into obj.
func (f *Framework) WaitForGone(ctx context.Context, obj client.Object) error {
	return f.poll(ctx, Timeout, func() (bool, error) {
		err := f.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj)
		if apierrors.IsNotFound(err) {
			return true, nil
		}

		return false, err
	}, "the %T %s is not gone", obj, obj.GetName())
}

// DeleteAndWait deletes the object when it exists, and waits until it is gone.
func (f *Framework) DeleteAndWait(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if err := client.IgnoreNotFound(f.Client.Delete(ctx, obj, opts...)); err != nil {
		return fmt.Errorf("delete the %T %s: %w", obj, obj.GetName(), err)
	}

	return f.WaitForGone(ctx, obj)
}

// poll calls done each [Interval], until it returns true or an error, or until the timeout.
func (f *Framework) poll(ctx context.Context, timeout time.Duration, done func() (bool, error), format string,
	args ...any,
) error {
	deadline := time.Now().Add(timeout)

	for {
		ok, err := done()
		if err != nil {
			return err
		}

		if ok {
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf(format+" after %s", append(args, timeout)...)
		}

		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), fmt.Errorf(format, args...))
		case <-time.After(Interval):
		}
	}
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
