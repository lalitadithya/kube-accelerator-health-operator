package mapper

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// The names of the specs of the ValidatingAdmissionPolicy of the node-agent.
const (
	// nodeAgentAccount is the ServiceAccount of the node-agent in the chart.
	nodeAgentAccount = "node-agent"
	// nodeMessage is the message of the policy for a pod of another node.
	nodeMessage = "the node-agent changes only the pods of the node of its token"
	// fieldsMessage is the message of the policy for a change of a field other than the device annotation.
	fieldsMessage = "the node-agent changes only the annotation accelerator-health.node.x-k8s.io/devices of a pod"
	// imagePatch is the JSON patch of the image of the workload container of a pod of createPod.
	imagePatch = `[{"op":"replace","path":"/spec/containers/0/image","value":"test.invalid/other"}]`
	// policyTimeout is the longest wait until the API server enforces a new policy.
	policyTimeout = 20 * time.Second
)

// policyFile is the spec of the ValidatingAdmissionPolicy of the node-agent in the chart, with no match condition.
var policyFile = filepath.Join(
	"..",
	"..",
	"..",
	"deploy",
	"kube-accelerator-health-operator",
	"files",
	"policies",
	"node-agent.yaml",
)

// installPolicy creates the policy of policyFile and its binding for the node-agent of the namespace, as in the chart.
func installPolicy(ctx context.Context, namespace string) {
	GinkgoHelper()

	data, err := os.ReadFile(policyFile)
	Expect(err).NotTo(HaveOccurred())

	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: namespace + "-node-agent"},
	}
	Expect(yaml.UnmarshalStrict(data, &policy.Spec)).To(Succeed())

	username := serviceaccount.MakeUsername(namespace, nodeAgentAccount)
	policy.Spec.MatchConditions = []admissionregistrationv1.MatchCondition{{
		Name:       "node-agent",
		Expression: fmt.Sprintf("request.userInfo.username == '%s'", username),
	}}

	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: policy.Name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        policy.Name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}

	for _, obj := range []client.Object{policy, binding} {
		Expect(env.Client.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
		})
	}
}

// nodeAgentClient returns a client of the node-agent of the namespace on the node: the token of its pod, and patchPods.
func nodeAgentClient(ctx context.Context, namespace, nodeName string) kubernetes.Interface {
	GinkgoHelper()

	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: nodeAgentAccount, Namespace: namespace}}
	Expect(env.Client.Create(ctx, account)).To(Succeed())

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("node-agent"), Namespace: namespace},
		Spec: corev1.PodSpec{
			NodeName:           nodeName,
			ServiceAccountName: nodeAgentAccount,
			Containers:         []corev1.Container{{Name: "node-agent", Image: "test.invalid/node-agent"}},
		},
	}
	Expect(env.Client.Create(ctx, pod)).To(Succeed())

	grant(ctx, serviceaccount.MakeUsername(namespace, nodeAgentAccount), patchPods)

	tokenRequest := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind:       "Pod",
				APIVersion: "v1",
				Name:       pod.Name,
				UID:        pod.UID,
			},
		},
	}

	tokenResponse, err := env.Clientset.CoreV1().
		ServiceAccounts(namespace).
		CreateToken(ctx, nodeAgentAccount, tokenRequest, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	config := rest.AnonymousClientConfig(env.Config)
	config.BearerToken = tokenResponse.Status.Token

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	return clientset
}

// The ValidatingAdmissionPolicy of the chart: the node-agent changes only the device annotation of pods of its node.
var _ = Describe("The ValidatingAdmissionPolicy of the node-agent in the chart", Ordered, ContinueOnFailure, func() {
	var (
		namespace, own, other string
		nodeAgentClientset    kubernetes.Interface
	)

	BeforeAll(func(ctx SpecContext) {
		namespace = createNamespace(ctx)
		own, other = uniqueName("node"), uniqueName("node")

		for _, name := range []string{own, other} {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
			Expect(env.Client.Create(ctx, node)).To(Succeed())
			DeferCleanup(func(ctx context.Context) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
			})
		}

		nodeAgentClientset = nodeAgentClient(ctx, namespace, own)
		installPolicy(ctx, namespace)

		canary := createPod(ctx, namespace, other, uniqueName("canary"), nil)
		Eventually(ctx, func() error {
			_, err := nodeAgentClientset.CoreV1().
				Pods(namespace).
				Patch(ctx, canary.Name, types.JSONPatchType, []byte(imagePatch), metav1.PatchOptions{
					DryRun: []string{metav1.DryRunAll},
				})

			return err
		}).
			WithTimeout(policyTimeout).
			Should(MatchError(ContainSubstring(nodeMessage)), "the API server enforces the policy")
	})

	It("lets the node-agent set and remove the device annotation of a pod of its node, with the patch of the mapper",
		func(ctx SpecContext) {
			pod := createPod(ctx, namespace, own, uniqueName("train"), map[string]string{"example.com/team": "a"})

			for _, value := range []any{`{"devices":{"nvidia.com/gpu":["GPU-1"]}}`, nil} {
				patch, err := annotationPatch(value)
				Expect(err).NotTo(HaveOccurred())

				_, err = nodeAgentClientset.CoreV1().
					Pods(namespace).
					Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name})
				Expect(err).NotTo(HaveOccurred(), "the device annotation %v", value)
			}

			Expect(annotationsOf(ctx, namespace, pod.Name)).To(Equal(map[string]string{"example.com/team": "a"}))
		})

	DescribeTable("refuses each other change of the node-agent, with the cause",
		func(ctx SpecContext, onOwnNode bool, patchType types.PatchType, patch, message string) {
			nodeName := other
			if onOwnNode {
				nodeName = own
			}

			pod := createPod(ctx, namespace, nodeName, uniqueName("train"), map[string]string{"example.com/team": "a"})

			_, err := nodeAgentClientset.CoreV1().
				Pods(namespace).
				Patch(ctx, pod.Name, patchType, []byte(patch), metav1.PatchOptions{FieldManager: Name})
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("the image of a pod of another node", false, types.JSONPatchType, imagePatch, nodeMessage),
		Entry("the image of a pod of its node", true, types.JSONPatchType, imagePatch, fieldsMessage),
		Entry(
			"the device annotation of a pod of another node",
			false,
			types.MergePatchType,
			`{"metadata":{"annotations":{"accelerator-health.node.x-k8s.io/devices":"{}"}}}`,
			nodeMessage,
		),
		Entry(
			"another annotation of a pod of its node",
			true,
			types.MergePatchType,
			`{"metadata":{"annotations":{"example.com/team":"b"}}}`,
			fieldsMessage,
		),
		Entry(
			"a label of a pod of its node",
			true,
			types.MergePatchType,
			`{"metadata":{"labels":{"example.com/team":"b"}}}`,
			fieldsMessage,
		),
		Entry(
			"a finalizer of a pod of its node",
			true,
			types.MergePatchType,
			`{"metadata":{"finalizers":["example.com/hold"]}}`,
			fieldsMessage,
		),
	)

	It("refuses a token of the node-agent with no node, such as a token that no pod binds", func(ctx SpecContext) {
		pod := createPod(ctx, namespace, own, uniqueName("train"), nil)

		tokenResponse, err := env.Clientset.CoreV1().
			ServiceAccounts(namespace).
			CreateToken(ctx, nodeAgentAccount, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		config := rest.AnonymousClientConfig(env.Config)
		config.BearerToken = tokenResponse.Status.Token

		unbound, err := kubernetes.NewForConfig(config)
		Expect(err).NotTo(HaveOccurred())

		_, err = unbound.CoreV1().
			Pods(namespace).
			Patch(
				ctx,
				pod.Name,
				types.MergePatchType,
				[]byte(`{"metadata":{"annotations":{"accelerator-health.node.x-k8s.io/devices":"{}"}}}`),
				metav1.PatchOptions{FieldManager: Name},
			)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring(nodeMessage)))
	})

	It("does not limit another user", func(ctx SpecContext) {
		pod := createPod(ctx, namespace, other, uniqueName("train"), nil)

		_, err := env.Clientset.CoreV1().
			Pods(namespace).
			Patch(ctx, pod.Name, types.JSONPatchType, []byte(imagePatch), metav1.PatchOptions{})
		Expect(err).NotTo(HaveOccurred())
	})
})
