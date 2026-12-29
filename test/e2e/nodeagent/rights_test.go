//go:build e2e

package nodeagent

import (
	"context"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The node-agent of the chart.
const (
	// nodeAgentAccount is the ServiceAccount of the node-agent.
	nodeAgentAccount = "node-agent"
	// nodeAgentSelector selects the node-agent pods.
	nodeAgentSelector = "app.kubernetes.io/component=node-agent"
	// otherNodeMessage is the message of the policy of the chart for a pod of another node.
	otherNodeMessage = "the node-agent changes only the pods of the node of its token"
	// devicePatch sets the device annotation of a pod, the one change that the policy allows.
	devicePatch = `{"metadata":{"annotations":{"accelerator-health.node.x-k8s.io/devices":"{}"}}}`
)

var _ = Describe("The rights of the node-agent", func() {
	It("let the token of a node-agent pod change the device annotation of a pod of its node, and of no pod of "+
		"another node", func(ctx SpecContext) {
		agentPod := nodeAgentPod(ctx)
		otherNode := nodeOtherThan(ctx, agentPod.Spec.NodeName)
		namespace := f.CreateNamespace(ctx, "node-agent")

		ownPod := f.CreatePods(ctx, namespace, agentPod.Spec.NodeName, 1, framework.PodOptions{})[0]
		otherPod := f.CreatePods(ctx, namespace, otherNode, 1, framework.PodOptions{})[0]
		agent := nodeAgentClient(ctx, agentPod)

		_, err := agent.CoreV1().
			Pods(namespace).
			Patch(ctx, ownPod, types.MergePatchType, []byte(devicePatch), metav1.PatchOptions{})
		Expect(err).NotTo(HaveOccurred(), "a pod of the node of the token")

		_, err = agent.CoreV1().
			Pods(namespace).
			Patch(ctx, otherPod, types.MergePatchType, []byte(devicePatch), metav1.PatchOptions{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "a pod of the node %s: %v", otherNode, err)
		Expect(err).To(MatchError(ContainSubstring(otherNodeMessage)))
	})
})

// nodeAgentPod returns a running node-agent pod.
func nodeAgentPod(ctx context.Context) *corev1.Pod {
	GinkgoHelper()

	pods, err := f.Clientset.CoreV1().
		Pods(framework.Namespace).
		List(ctx, metav1.ListOptions{LabelSelector: nodeAgentSelector})
	Expect(err).NotTo(HaveOccurred())

	index := slices.IndexFunc(pods.Items, func(pod corev1.Pod) bool {
		return pod.Status.Phase == corev1.PodRunning
	})
	Expect(index).NotTo(BeNumerically("<", 0), "no node-agent pod runs")

	return &pods.Items[index]
}

// nodeOtherThan returns a KWOK node that is not nodeName.
func nodeOtherThan(ctx context.Context, nodeName string) string {
	GinkgoHelper()

	names, err := f.Nodes(ctx, framework.KWOK)
	Expect(err).NotTo(HaveOccurred())

	index := slices.IndexFunc(names, func(name string) bool { return name != nodeName })
	Expect(index).NotTo(BeNumerically("<", 0), "the cluster has no other node")

	return names[index]
}

// nodeAgentClient returns a client with a token of the node-agent account bound to pod, as the kubelet gives it.
func nodeAgentClient(ctx context.Context, pod *corev1.Pod) kubernetes.Interface {
	GinkgoHelper()

	expirationSeconds := int64(600)
	tokenRequest := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			ExpirationSeconds: &expirationSeconds,
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind:       "Pod",
				APIVersion: "v1",
				Name:       pod.Name,
				UID:        pod.UID,
			},
		},
	}

	issued, err := f.Clientset.CoreV1().
		ServiceAccounts(framework.Namespace).
		CreateToken(ctx, nodeAgentAccount, tokenRequest, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	config := rest.AnonymousClientConfig(f.Config)
	config.BearerToken = issued.Status.Token

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	return clientset
}
