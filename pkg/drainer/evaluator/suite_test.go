package evaluator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestEvaluator(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Drainer Evaluator Suite")
}

// env is the API server that the specs share.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// names counts the objects that the specs create, so each object has a name of its own.
var names atomic.Int64

// uniqueName returns a name that starts with prefix and that no other object of the suite has.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, names.Add(1))
}

// createPolicy creates a DrainPolicy with rules, and deletes it at the end of the spec. LoadPolicies reads every
// DrainPolicy, so each spec deletes its own before the next spec loads.
func createPolicy(ctx context.Context, rules ...v1alpha1.DrainRule) *v1alpha1.DrainPolicy {
	policy := &v1alpha1.DrainPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec:       v1alpha1.DrainPolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return policy
}

// nodeMatch returns a match of one Node rule with expression.
func nodeMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}}
}

// createNamespace creates a namespace with a unique name. envtest runs no namespace controller, so the namespace and
// its objects stay after the spec; their names are unique, so no other spec reads them.
func createNamespace(ctx context.Context) string {
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("ns")}}
	Expect(env.Client.Create(ctx, namespace)).To(Succeed())

	return namespace.Name
}

// createPod creates a pod of the node with labels, and force-deletes it at the end of the spec.
func createPod(ctx context.Context, namespace, name, nodeName string, labels map[string]string) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: labels},
		Spec: corev1.PodSpec{NodeName: nodeName,
			Containers: []corev1.Container{{Name: "worker", Image: "busybox"}}},
	}
	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		err := env.Clientset.CoreV1().Pods(namespace).Delete(ctx, name,
			metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))})
		if !apierrors.IsNotFound(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	})

	return pod
}
