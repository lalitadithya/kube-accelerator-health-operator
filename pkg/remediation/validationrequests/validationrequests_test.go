package validationrequests

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// dcgmDiag is the ValidationTest of the requests of the specs.
const dcgmDiag = "dcgm-diag-test"

// requestName returns the name of the ValidationRequest of the specs for the node named node.
func requestName(node string) string {
	return node + "-reboot"
}

// createIncident creates the Incident of the node named name, and deletes it and its request after the spec.
func createIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{NodeMeta: &v1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")}}}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		request := &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: requestName(name)}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, request))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return incident
}

// createRequest creates the ValidationRequest named name of the node named node, which owner controls.
func createRequest(ctx context.Context, name, node string, owner *v1alpha1.Incident) *v1alpha1.ValidationRequest {
	GinkgoHelper()

	request := &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name, OwnerReferences: []metav1.OwnerReference{
			*metav1.NewControllerRef(owner, v1alpha1.GroupVersion.WithKind("Incident"))}},
		Spec: v1alpha1.ValidationRequestSpec{Targets: []v1alpha1.ValidationTarget{{Name: node}},
			Tests: []string{dcgmDiag}, Trigger: v1alpha1.ValidationTriggerRevalidation},
	}
	Expect(env.Client.Create(ctx, request)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, request))).To(Succeed())
	})

	return request
}

var _ = Describe("The create of a ValidationRequest", func() {
	var incident *v1alpha1.Incident

	BeforeEach(func(ctx SpecContext) {
		incident = createIncident(ctx, "node-"+utilrand.String(6))
	})

	It("creates the request of the tests on the target with the trigger Revalidation, which the Incident controls, "+
		"and reuses it", func(ctx SpecContext) {
		requests := NewClient(env.Client, env.Scheme)
		target := v1alpha1.ValidationTarget{Name: incident.Name}

		request, err := requests.Create(ctx, incident, requestName(incident.Name), target, []string{dcgmDiag})
		Expect(err).NotTo(HaveOccurred())

		stored := &v1alpha1.ValidationRequest{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: requestName(incident.Name)}, stored)).To(Succeed())
		Expect(stored.Spec).To(Equal(v1alpha1.ValidationRequestSpec{Targets: []v1alpha1.ValidationTarget{target},
			Tests: []string{dcgmDiag}, Trigger: v1alpha1.ValidationTriggerRevalidation}))
		Expect(metav1.IsControlledBy(stored, incident)).To(BeTrue())
		Expect(request.UID).To(Equal(stored.UID))

		again, err := requests.Create(ctx, incident, requestName(incident.Name), target, []string{dcgmDiag})
		Expect(err).NotTo(HaveOccurred())
		Expect(again.UID).To(Equal(stored.UID))

		read, err := requests.Get(ctx, incident, requestName(incident.Name))
		Expect(err).NotTo(HaveOccurred())
		Expect(read.UID).To(Equal(stored.UID))
	})

	It("reports the request with its name that the Incident of another node controls as another owner",
		func(ctx SpecContext) {
			other := createIncident(ctx, "node-"+utilrand.String(6))
			createRequest(ctx, requestName(incident.Name), other.Name, other)
			requests := NewClient(env.Client, env.Scheme)

			_, err := requests.Create(ctx, incident, requestName(incident.Name),
				v1alpha1.ValidationTarget{Name: incident.Name}, []string{dcgmDiag})
			Expect(kubeclient.IsCollision(err)).To(BeTrue())
			Expect(err).To(MatchError(kubeclient.ErrOwnerMismatch))
			Expect(err).To(MatchError(kubeclient.ErrOtherOwner))

			_, err = requests.Get(ctx, incident, requestName(incident.Name))
			Expect(err).To(MatchError(kubeclient.ErrOtherOwner))
		})

	It("reports the request of an earlier Incident of the node as a mismatch, and not as another owner",
		func(ctx SpecContext) {
			createRequest(ctx, requestName(incident.Name), incident.Name, incident)
			Expect(env.Client.Delete(ctx, incident)).To(Succeed())
			Eventually(func() bool {
				return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident),
					&v1alpha1.Incident{}))
			}).Should(BeTrue())

			again := createIncident(ctx, incident.Name)
			requests := NewClient(env.Client, env.Scheme)

			_, err := requests.Create(ctx, again, requestName(again.Name), v1alpha1.ValidationTarget{Name: again.Name},
				[]string{dcgmDiag})
			Expect(kubeclient.IsCollision(err)).To(BeTrue())
			Expect(err).To(MatchError(kubeclient.ErrOwnerMismatch))
			Expect(err).NotTo(MatchError(kubeclient.ErrOtherOwner))

			_, err = requests.Get(ctx, again, requestName(again.Name))
			Expect(err).To(MatchError(kubeclient.ErrOwnerMismatch))
			Expect(err).NotTo(MatchError(kubeclient.ErrOtherOwner))
		})
})
