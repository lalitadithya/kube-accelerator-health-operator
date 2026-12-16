package validation

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/validation"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// exampleTest reads the ValidationTest name of examples/validationtest.yaml.
func exampleTest(name string) *v1alpha1.ValidationTest {
	GinkgoHelper()

	f, err := os.Open(filepath.Join("..", "..", "..", "examples", "validationtest.yaml"))
	Expect(err).NotTo(HaveOccurred())

	defer func() { Expect(f.Close()).To(Succeed()) }()

	decoder := utilyaml.NewYAMLOrJSONDecoder(f, 4096)

	for {
		vt := &v1alpha1.ValidationTest{}

		err := decoder.Decode(vt)
		if errors.Is(err, io.EOF) {
			break
		}

		Expect(err).NotTo(HaveOccurred())

		if vt.Name == name {
			return vt
		}
	}

	Fail("examples/validationtest.yaml has no ValidationTest " + name)

	return nil
}

// toleratesTaint reports whether one of tolerations tolerates taint.
func toleratesTaint(tolerations []corev1.Toleration, taint corev1.Taint) bool {
	for i := range tolerations {
		if tolerations[i].ToleratesTaint(GinkgoLogr, &taint, false) {
			return true
		}
	}

	return false
}

var _ = Describe("The names of the test groups and of the test resources", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider_test.go: TestGroupNameAndAttemptObjectName
	DescribeTable("builds an object name for each attempt that is a valid DNS-1123 label",
		func(grp string, tests []string, index int, vrName string, attemptNumber int, expectedObjectName string) {
			if grp == "" {
				grp = groupName(tests, index)
			}

			objectName := attemptObjectName(vrName, grp, attemptNumber)

			Expect(len(objectName)).To(BeNumerically("<=", validation.DNS1123LabelMaxLength))
			Expect(validation.IsDNS1123Label(objectName)).To(BeEmpty())
			Expect(objectName).To(Equal(expectedObjectName))
		},
		Entry("no truncation or hashing",
			"", []string{"dcgm-level4"}, 1, "vr-abc123", 1, "vr-abc123-dcgm-level4-group-1-1"),
		Entry("vrName-groupName exact fit",
			"", []string{"basic"}, 1, strings.Repeat("v", 47), 1, strings.Repeat("v", 47)+"-basic-group-1-1"),
		Entry("long vrName hash-truncated",
			"", []string{"basic"}, 1, strings.Repeat("v", 250), 5, strings.Repeat("v", 52)+"-28a1549a-5"),
		Entry("long test names hash-truncated",
			"", []string{strings.Repeat("x", 60), strings.Repeat("y", 60), strings.Repeat("z", 60)}, 3,
			strings.Repeat("v", 80), 2, strings.Repeat("v", 52)+"-56a54bf0-2"),
		Entry("long test names hash-truncated, short vrName preserved",
			"", []string{strings.Repeat("a", 60)}, 1, "vr", 1, "vr-"+strings.Repeat("a", 49)+"-46f4f3e0-1"),
		Entry("groupName has no length cap of its own, so a long one is still hashed by attemptObjectName",
			strings.Repeat("a", 62), nil, 0, "vr", 1, "vr-"+strings.Repeat("a", 49)+"-8d56861e-1"),
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups_test.go: TestGroupNameAvoidsCollisions
	It("gives distinct names to the groups of tests whose names share a long start", func() {
		prefix := strings.Repeat("a", 42)
		nameA := groupName([]string{prefix + "-alpha"}, 1)
		nameB := groupName([]string{prefix + "-beta"}, 1)

		Expect(nameA).NotTo(Equal(nameB))
		Expect(attemptObjectName("vr", nameA, 1)).NotTo(Equal(attemptObjectName("vr", nameB, 1)))
	})
})

var _ = Describe("The test resource of an example ValidationTest", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider_test.go: chart k8s-job-template.yaml renders a Job that the API server accepts and that tolerates every NoExecute taint
	// The ValidationTests of examples/validationtest.yaml stand for the default templates of the chart of NVSentinel.
	// A deliberate difference: the core binds the pod to its node with nodeName in place of a toleration of the cordon
	// taint, so the scheduler does not place the pod, and NoSchedule taints such as the cordon do not keep it off the
	// node.
	DescribeTable("renders a resource that the API server accepts and that tolerates every NoExecute taint",
		func(ctx SpecContext, testName string) {
			namespace := "render-" + utilrand.String(6)
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}
			Expect(env.Client.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, ns))).To(Succeed())
			})

			// The API server validates the example, and sets its defaults.
			vt := exampleTest(testName)
			Expect(env.Client.Create(ctx, vt)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, vt))).To(Succeed())
			})
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(vt), vt)).To(Succeed())

			t, err := newTest(vt, cached.RESTMapper())
			Expect(err).NotTo(HaveOccurred())
			Expect(t.unsupported).To(BeEmpty())

			r := NewReconciler(cached, env.Client, informers, env.Scheme, &Tests{tests: map[string]*test{t.name: t}},
				namespace)
			vr := &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: "vr-chart-template"}}
			group := &v1alpha1.TestGroupStatus{
				Name:  groupName([]string{testName}, 1),
				Tests: []string{testName},
				Nodes: []string{"node-chart-template"},
			}

			u, err := r.renderTestGroupObject(vr, group, t, attemptObjectName(vr.Name, group.Name, 1))
			Expect(err).NotTo(HaveOccurred())
			Expect(u.GetNamespace()).To(Equal(namespace))
			Expect(u.GetName()).To(Equal(attemptObjectName(vr.Name, group.Name, 1)))

			// A dry-run create runs API server validation, which rejects an invalid toleration such as an empty key
			// with an operator other than Exists.
			var podSpec corev1.PodSpec

			deadline := ptr.To(int64(t.timeout().Seconds()))

			switch t.kind {
			case kindJob:
				job := &batchv1.Job{}
				Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, job)).To(Succeed())
				Expect(env.Client.Create(ctx, job, client.DryRunAll)).To(Succeed())
				Expect(job.Spec.BackoffLimit).To(Equal(ptr.To[int32](0)))
				Expect(job.Spec.ActiveDeadlineSeconds).To(Equal(deadline))
				Expect(job.Spec.TTLSecondsAfterFinished).To(BeNil())

				podSpec = job.Spec.Template.Spec
			case kindPod:
				pod := &corev1.Pod{}
				Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, pod)).To(Succeed())
				Expect(env.Client.Create(ctx, pod, client.DryRunAll)).To(Succeed())
				Expect(pod.Spec.ActiveDeadlineSeconds).To(Equal(deadline))

				podSpec = pod.Spec
			case kindRunner:
				Fail("the example is not a Job or a Pod")
			}

			Expect(podSpec.RestartPolicy).To(Equal(corev1.RestartPolicyNever))

			By("tolerating NoExecute taints that are not configured anywhere")
			for _, taint := range []corev1.Taint{
				{Key: "example.com/bringup", Value: "in-progress", Effect: corev1.TaintEffectNoExecute},
				{Key: "example.com/maintenance", Effect: corev1.TaintEffectNoExecute},
			} {
				Expect(toleratesTaint(podSpec.Tolerations, taint)).To(BeTrue(), "taint %s=%s:%s", taint.Key,
					taint.Value, taint.Effect)
			}

			By("binding the pod to its node, so that the cordon taint does not keep it off the node")
			Expect(podSpec.NodeName).To(Equal("node-chart-template"))

			By("not widening the wildcard to other effects")
			Expect(toleratesTaint(podSpec.Tolerations, corev1.Taint{
				Key: "example.com/bringup", Value: "in-progress", Effect: corev1.TaintEffectNoSchedule,
			})).To(BeFalse())
		},
		Entry("the Job of dcgm-diag-test", "dcgm-diag-test"),
		Entry("the Pod of preflight-dcgm-diag", "preflight-dcgm-diag"),
	)
})
