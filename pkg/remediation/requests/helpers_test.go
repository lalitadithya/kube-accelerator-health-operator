package requests

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// createIncident creates the Incident of the node named name, the owner of its requests. It deletes the Incident and
// its request after the spec, because envtest runs no garbage collector.
func createIncident(ctx context.Context, name string) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		request := &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: stage.RequestName(name)}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, request))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return incident
}

// newClient returns the Client of the stage, which reads and writes the API server.
func newClient() *Client {
	return NewClient(env.Client, env.Client, env.Scheme)
}

// forbiddenClient returns a client of a user with no permission: the API server refuses each of its calls.
func forbiddenClient() client.Client {
	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "nobody"}

	c, err := client.New(cfg, client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// nodeSelector selects the node named node.
func nodeSelector(node string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
}

// createRequest creates the RemediationRequest named name for node, controlled by owner when it is not nil, and
// deletes it after the spec.
func createRequest(ctx context.Context, name, node string, owner *v1alpha1.Incident) *v1alpha1.RemediationRequest {
	request := &v1alpha1.RemediationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.RemediationRequestSpec{ImpactSelector: nodeSelector(node), RecoveryAction: "REBOOT"},
	}

	if owner != nil {
		request.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(owner,
			v1alpha1.GroupVersion.WithKind("Incident"))}
	}

	Expect(env.Client.Create(ctx, request)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, request))).To(Succeed())
	})

	return request
}

// condition is a condition of a RemediationRequest, as a remediation plugin sets it.
func condition(conditionType string, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
}

// report sets the conditions of the RemediationRequest named name, as its remediation plugin does.
func report(ctx context.Context, name string, conditions ...metav1.Condition) {
	request := &v1alpha1.RemediationRequest{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, request)).To(Succeed())

	request.Status.Conditions = conditions
	Expect(env.Client.Status().Update(ctx, request)).To(Succeed())
}

// exists reports whether the RemediationRequest named name exists.
func exists(ctx context.Context, name string) bool {
	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.RemediationRequest{})
	if apierrors.IsNotFound(err) {
		return false
	}

	Expect(err).NotTo(HaveOccurred())

	return true
}
