package testenv_test

import (
	"context"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestTestEnv runs the specs of the test environment.
func TestTestEnv(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Test Environment Suite")
}

// env is the API server of the specs.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

var _ = Describe("The API server of the tests", func() {
	It("serves the CRDs of the chart, with their validation", func(ctx context.Context) {
		full := testenv.FullIncident()
		incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: full.Name}, Spec: full.Spec}
		Expect(env.Client.Create(ctx, incident)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
		})
		Expect(incident.Spec).To(Equal(full.Spec), "the schema keeps each field of the spec")

		invalid := &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: "smoke-invalid"},
			Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{{
				Type:   "NotAType",
				Impact: []v1alpha1.Impact{{Reason: "system:serviceaccount:monitors:gpu-monitor/GpuXidError"}},
			}}},
		}
		Expect(apierrors.IsInvalid(env.Client.Create(ctx, invalid))).To(BeTrue())
	})

	It("takes the status of a stage with server-side apply", func(ctx context.Context) {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "smoke-apply"}}
		Expect(env.Client.Create(ctx, node)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, node)).To(Succeed()) })

		incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: "smoke-apply"},
			Spec: v1alpha1.IncidentSpec{NodeMeta: &v1alpha1.NodeMeta{Name: node.Name, UID: node.UID}}}
		Expect(env.Client.Create(ctx, incident)).To(Succeed())
		DeferCleanup(func(ctx context.Context) { Expect(env.Client.Delete(ctx, incident)).To(Succeed()) })

		condition := v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded, "smoke test")
		_, err := stage.Record(ctx, env.Client, incident, "quarantine",
			&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}}, condition)
		Expect(err).NotTo(HaveOccurred())

		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), incident)).To(Succeed())
		Expect(incident.Status.Quarantine).NotTo(BeNil())
		Expect(incident.Status.Quarantine.ObservedGeneration).To(BeEquivalentTo(1))
		Expect(meta.IsStatusConditionTrue(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(BeTrue())
	})
})
