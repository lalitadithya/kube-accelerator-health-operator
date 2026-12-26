package app_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app"
)

// workerMetric is the number of the concurrent passes of a controller, which controller-runtime sets at its start.
const workerMetric = "controller_runtime_max_concurrent_reconciles"

// create creates object, and deletes it at the end of the spec.
func create(ctx context.Context, object client.Object) {
	GinkgoHelper()

	Expect(env.Client.Create(ctx, object)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed()) })
}

// watches returns the number of the watches of resource that the API server serves now.
func watches(ctx context.Context, g Gomega, resource string) int {
	body, err := env.Clientset.CoreV1().
		RESTClient().
		Get().
		AbsPath("/metrics").
		DoRaw(ctx)
	g.Expect(err).NotTo(HaveOccurred())

	count := 0

	for line := range strings.SplitSeq(string(body), "\n") {
		watchSample := strings.HasPrefix(line, "apiserver_longrunning_requests{") && strings.Contains(line, `verb="WATCH"`)
		ofResource := strings.Contains(line, `resource="`+resource+`"`)

		if !watchSample || !ofResource {
			continue
		}

		fields := strings.Fields(line)

		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		g.Expect(err).NotTo(HaveOccurred())

		count += int(value)
	}

	return count
}

// sharedKinds are the kinds of the shared cache of the controllers.
var sharedKinds = []string{"nodes", "pods", "incidents", "validationrequests", "remediationrequests", "drainrequests"}

// One process runs each controller. The controllers share one informer of each kind.
var _ = Describe("The controller-manager", func() {
	It("runs each controller by default with 16 workers, the newnode controller with 1, and with one watch of each "+
		"kind for all the controllers",
		func(ctx SpecContext) {
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tests-" + utilrand.String(6)}}
			create(ctx, namespace)

			before := map[string]int{}
			for _, kind := range sharedKinds {
				before[kind] = watches(ctx, Default, kind)
			}

			controllerManager := startReplica(
				"--leader-elect=false",
				"--test-namespace="+namespace.Name,
				"--log-collector-pod-file="+writePodFile("apiVersion: v1\nkind: Pod\nspec:\n  containers: []\n"),
				"--log-collector-namespace="+namespace.Name,
				"--drain-request-namespace="+namespace.Name,
			)

			workers := map[string]float64{
				"quarantine":          16,
				"drainer":             16,
				"logcollector":        16,
				"remediation":         16,
				"validation":          16,
				"newnode":             1,
				"newnodegate":         16,
				"preflight":           16,
				"incident-controller": 16,
			}
			for name, count := range workers {
				Eventually(controllerManager.metric).
					WithArguments(workerMetric, `controller="`+name+`"`).
					Should(Equal(count), name)
			}

			Eventually(func(g Gomega) {
				for _, kind := range sharedKinds {
					g.Expect(watches(ctx, g, kind)).To(Equal(before[kind]+1), kind)
				}
			}).Should(Succeed())
		})

	It("runs only the controllers of --controllers", func() {
		controllerManager := startReplica(
			"--leader-elect=false",
			"--controllers=*,-quarantine,-drainer,-logcollector,-remediation,-validation,-newnode,-newnodegate",
		)

		Eventually(controllerManager.metric).
			WithArguments(workerMetric, incidentController).
			Should(Equal(16.0))
		Consistently(controllerManager.metric).
			WithArguments(workerMetric, `controller="quarantine"`).
			Should(Equal(-1.0))
	})
})

// createAll creates the objects, and deletes them at the end of the spec.
func createAll(ctx context.Context, objects ...client.Object) {
	GinkgoHelper()

	for _, obj := range objects {
		create(ctx, obj)
	}
}

// managerKubeconfig returns the kubeconfig file of a user with the rights of the manager: its cache and its policies.
func managerKubeconfig(ctx context.Context, user, serviceAccount string) string {
	GinkgoHelper()

	authenticated, err := env.AddUser(user)
	Expect(err).NotTo(HaveOccurred())

	kubeconfigData, err := authenticated.KubeConfig()
	Expect(err).NotTo(HaveOccurred())

	kubeconfigFile := filepath.Join(GinkgoT().TempDir(), "kubeconfig")
	Expect(os.WriteFile(kubeconfigFile, kubeconfigData, 0o600)).To(Succeed())

	subjects := []rbacv1.Subject{{
		APIGroup: rbacv1.GroupName,
		Kind:     rbacv1.UserKind,
		Name:     user,
	}}
	createAll(
		ctx,
		&rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: user},
			Rules: []rbacv1.PolicyRule{
				{
					APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
					Resources: []string{"incidents", "validationrequests", "drainrequests"},
					Verbs:     []string{"list", "watch"},
				},
				{
					APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
					Resources: []string{"pipelinepolicies", "lifecyclepolicies"},
					Verbs:     []string{"list"},
				},
				{
					APIGroups: []string{""},
					Resources: []string{"nodes", "pods"},
					Verbs:     []string{"list", "watch"},
				},
				{
					APIGroups: []string{"resource.k8s.io"},
					Resources: []string{"resourceslices"},
					Verbs:     []string{"list", "watch"},
				},
			},
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: user},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "ClusterRole",
				Name:     user,
			},
			Subjects: subjects,
		},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: user, Namespace: metav1.NamespaceDefault},
			Rules: []rbacv1.PolicyRule{
				{
					APIGroups:     []string{""},
					Resources:     []string{"serviceaccounts"},
					Verbs:         []string{"get"},
					ResourceNames: []string{serviceAccount},
				},
				{
					APIGroups:     []string{""},
					Resources:     []string{"serviceaccounts/token"},
					Verbs:         []string{"create"},
					ResourceNames: []string{serviceAccount},
				},
			},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: user, Namespace: metav1.NamespaceDefault},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "Role",
				Name:     user,
			},
			Subjects: subjects,
		},
	)

	return kubeconfigFile
}

// allowed reports whether the user may delete the Incidents.
func allowed(ctx context.Context, g Gomega, user string) bool {
	review := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User: user,
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb:     "delete",
				Group:    incidentv1alpha1.GroupVersion.Group,
				Resource: "incidents",
			},
		},
	}
	g.Expect(env.Client.Create(ctx, review)).To(Succeed())

	return review.Status.Allowed
}

// The client of a controller with --use-service-account-credentials, which has the token of its own ServiceAccount.
var _ = Describe("The client of a controller", func() {
	It("sends the requests of the controller with the token of its ServiceAccount", func(ctx SpecContext) {
		user := "manager-" + utilrand.String(6)
		serviceAccount := app.ServiceAccountName("incident")
		kubeconfigFile := managerKubeconfig(ctx, user, serviceAccount)

		subjects := []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      serviceAccount,
			Namespace: metav1.NamespaceDefault,
		}}
		createAll(
			ctx,
			&corev1.ServiceAccount{
				ObjectMeta: metav1.ObjectMeta{Name: serviceAccount, Namespace: metav1.NamespaceDefault},
			},
			&rbacv1.ClusterRole{
				ObjectMeta: metav1.ObjectMeta{Name: user + "-incident"},
				Rules: []rbacv1.PolicyRule{{
					APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
					Resources: []string{"incidents"},
					Verbs:     []string{"get", "delete"},
				}},
			},
			&rbacv1.ClusterRoleBinding{
				ObjectMeta: metav1.ObjectMeta{Name: user + "-incident"},
				RoleRef: rbacv1.RoleRef{
					APIGroup: rbacv1.GroupName,
					Kind:     "ClusterRole",
					Name:     user + "-incident",
				},
				Subjects: subjects,
			},
		)

		Eventually(func(g Gomega) {
			g.Expect(allowed(ctx, g, "system:serviceaccount:default:"+serviceAccount)).To(BeTrue())
		}).Should(Succeed())
		Expect(allowed(ctx, Default, user)).To(BeFalse(), "the manager may not delete an Incident")

		startReplicaAs(
			kubeconfigFile,
			"--controllers=incident",
			"--leader-elect=false",
			"--use-service-account-credentials=true",
			"--service-account-namespace="+metav1.NamespaceDefault,
		)

		expectDeletedByTTL(ctx, "credentials-released-node")
	})
})
