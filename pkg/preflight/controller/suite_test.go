package controller

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestController runs the specs of the preflight controller.
func TestController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Preflight Controller Suite")
}

// serviceAccount is the ServiceAccount of the controller in the chart.
const serviceAccount = "preflight-controller"

// env is the API server of the suite, which serves the native PodGroups.
var env *testenv.Environment

var _ = BeforeSuite(func(ctx SpecContext) {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)
	EnforceDefaultTimeoutsWhenUsingContexts()

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	_, err = envtest.InstallCRDs(env.Config, envtest.CRDInstallOptions{
		Scheme: env.Scheme,
		CRDs:   []*apiextensionsv1.CustomResourceDefinition{standInPodGroupCRD()},
	})
	Expect(err).NotTo(HaveOccurred())

	standInPodGroupReader := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name: "stand-in-pod-groups",
			Labels: map[string]string{
				incidentv1alpha1.AggregateToPreflightLabel: incidentv1alpha1.AggregateToPreflightLabelValue,
			},
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{standInPodGroups.Group},
			Resources: []string{standInPodGroups.Resource},
			Verbs:     []string{"get"},
		}},
	}
	Expect(env.Client.Create(ctx, standInPodGroupReader)).To(Succeed())
	Expect(env.InstallRBAC(ctx)).To(Succeed())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
