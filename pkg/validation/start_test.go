package validation

import (
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// errNodeRead is the error of each live read of a Node of nodeReadFailure.
var errNodeRead = errors.New("the spec fails the live reads of the Nodes")

// nodeReadFailure is the reader of the live API of the passes, which fails each read of a Node.
type nodeReadFailure struct {
	client.Reader
}

// Get fails the read of a Node, and reads the other kinds from the API server.
func (f nodeReadFailure) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, isNode := obj.(*corev1.Node); isNode {
		return errNodeRead
	}

	return f.Reader.Get(ctx, key, obj, opts...)
}

var _ = Describe("The start of a ValidationRequest", func() {
	It("records Pending and the start time before it reads the nodes, keeps them while the reads fail, and shows the "+
		"error in Validated",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, nodeName := harness.name("vr"), harness.name("uncached-node")
			harness.createRequest(ctx, name, []string{nodeName}, "basic")
			harness.reconciler.APIReader = nodeReadFailure{Reader: harness.reconciler.APIReader}

			Expect(harness.pass(ctx, name)).To(Succeed())

			pending := get(ctx, name)
			Expect(pending.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
			Expect(pending.Status.StartTime).NotTo(BeNil())
			Expect(normalized(pending.Status).Conditions).To(Equal(
				validated(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "The tests wait to start"),
			))

			Expect(harness.pass(ctx, name)).To(MatchError(errNodeRead))

			failed := get(ctx, name)
			Expect(failed.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
			Expect(failed.Status.StartTime).To(Equal(pending.Status.StartTime))
			Expect(meta.FindStatusCondition(failed.Status.Conditions, incidentv1alpha1.ConditionValidated)).To(And(
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", incidentv1alpha1.ReasonInProgress),
				HaveField("Message", And(
					HavePrefix("The tests wait to start: failed to decide the status: failed to build the test groups"),
					ContainSubstring(errNodeRead.Error()),
				)),
			), "the condition shows the error of the pass")
		},
	)
})
