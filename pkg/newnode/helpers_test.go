package newnode

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// The labels, the tests and the times of the specs.
const (
	// specLabel is the label of the nodes of a spec, with the name of the spec as value.
	specLabel = "example.com/spec"
	// rackLabel is the label that groups the new nodes of a rule with groupBy.
	rackLabel = "example.com/rack"
	// dcgmTest is the ValidationTest of the rules of the specs.
	dcgmTest = "dcgm-diag"
	// ncclTest is the ValidationTest of a second rule.
	ncclTest = "nccl-all-reduce"
	// period is the batch period of the specs that collect nodes into a batch.
	period = time.Second
	// timeout is the longest wait of a spec for the reconciler.
	timeout = 30 * time.Second
	// quiet is the time of a check that nothing happens: longer than period.
	quiet = 1500 * time.Millisecond
)

// gate is the gate taint of the new nodes of the specs.
var gate = corev1.Taint{Key: "example.com/new-node", Effect: corev1.TaintEffectNoSchedule}

// tests are the ValidationTests of the test files that the specs give to the reconciler.
var tests = map[string]*incidentv1alpha1.ValidationTest{dcgmTest: {}, ncclTest: {}}

// specName returns a name that is new in the suite, for the policy and the nodes of a spec.
func specName() string {
	return "spec-" + utilrand.String(6)
}

// newNodeRule returns the NewNode rule name that runs test on the nodes of spec that each extra Node rule also matches.
func newNodeRule(spec, name, test string, extra ...string) incidentv1alpha1.LifecycleRule {
	specMatch := fmt.Sprintf(
		"'%s' in node.metadata.labels && node.metadata.labels['%s'] == '%s'",
		specLabel,
		specLabel,
		spec,
	)
	rules := []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindNode, Expression: specMatch}}

	for _, expression := range extra {
		rules = append(rules, incidentv1alpha1.Rule{Kind: incidentv1alpha1.RuleKindNode, Expression: expression})
	}

	return incidentv1alpha1.LifecycleRule{
		Name:    name,
		Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
		Match:   incidentv1alpha1.Match{All: rules},
		Tests:   []incidentv1alpha1.ValidationTestReference{{Name: test}},
	}
}

// createPolicy creates the LifecyclePolicy of the spec with the rules, and deletes it, its nodes and requests after.
func createPolicy(ctx context.Context, spec string, rules ...incidentv1alpha1.LifecycleRule) {
	GinkgoHelper()

	policy := &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: spec},
		Spec:       incidentv1alpha1.LifecyclePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())

	DeferCleanup(func(ctx context.Context) {
		Expect(env.Client.Delete(ctx, policy)).To(Succeed())

		nodes := &corev1.NodeList{}
		Expect(env.Client.List(ctx, nodes)).To(Succeed())

		for _, node := range nodes.Items {
			if strings.HasPrefix(node.Name, spec+"-") {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &node))).To(Succeed())
			}
		}

		Expect(env.Client.DeleteAllOf(ctx, &incidentv1alpha1.ValidationRequest{})).To(Succeed())
	})
}

// startReconciler runs the newnode reconciler with the batch period, which reads the cache through reads, until stop.
func startReconciler(ctx context.Context, batchPeriod time.Duration, reads interceptor.Funcs) (stop func()) {
	GinkgoHelper()

	policies, err := lifecyclepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	pipelinePolicies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	rules := lifecyclepolicy.Rules(policies, incidentv1alpha1.LifecycleTriggerNewNode)

	options := env.ManagerOptions()
	options.Cache = healthcache.Options(pipelinePolicies, rules, nil, nil)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())

	Expect(healthcache.SetupResourceSliceIndex(ctx, mgr.GetCache(), rules, nil)).To(Succeed())

	config := configWith(ctx, newNodeRules)

	cached, err := client.NewWithWatch(config, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: mgr.GetCache()},
	})
	Expect(err).NotTo(HaveOccurred())

	live, err := client.New(config, client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	reconciler, err := NewReconciler(interceptor.NewClient(cached, reads), live, policies, tests, &gate, batchPeriod)
	Expect(err).NotTo(HaveOccurred())
	Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	stop = func() {
		cancel()
		Eventually(done).
			WithTimeout(timeout).
			Should(BeClosed())
	}
	DeferCleanup(stop)

	return stop
}

// startGateReconciler runs the gate reconciler with the criteria, as the controller-manager does, until the spec ends.
func startGateReconciler(ctx context.Context, criteria *readiness.Criteria) {
	GinkgoHelper()

	policies, err := lifecyclepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	pipelinePolicies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	rules := lifecyclepolicy.Rules(policies, incidentv1alpha1.LifecycleTriggerNewNode)

	options := env.ManagerOptions()
	options.Cache = healthcache.Options(pipelinePolicies, rules, criteria, nil)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.SetupResourceSliceIndex(ctx, mgr.GetCache(), rules, criteria)).To(Succeed())

	config := configWith(ctx, gateRules)

	cached, err := client.New(config, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: mgr.GetCache()},
	})
	Expect(err).NotTo(HaveOccurred())

	live, err := client.New(config, client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	gateReconciler := NewGateReconciler(cached, live, &gate, criteria)
	Expect(gateReconciler.SetupWithManager(mgr)).To(Succeed())

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).
			WithTimeout(timeout).
			Should(BeClosed())
	})
}

// newNodeRules are the rules of the ClusterRole of the newnode controller in the chart.
var newNodeRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"validationrequests"},
		Verbs:     []string{"get", "list", "watch", "create"},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"nodes"},
		Verbs:     []string{"get", "list", "watch"},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"nodes/status"},
		Verbs:     []string{"patch"},
	},
}

// gateRules are the rules of the ClusterRole of the newnodegate controller in the chart.
var gateRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"validationrequests"},
		Verbs:     []string{"get", "list", "watch"},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"nodes"},
		Verbs:     []string{"get", "list", "watch", "patch"},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"nodes/status"},
		Verbs:     []string{"patch"},
	},
}

// configWith returns the config of a user with only rules, after the authorizer allows them.
func configWith(ctx context.Context, rules []rbacv1.PolicyRule) *rest.Config {
	GinkgoHelper()

	user := specName()
	subjects := []rbacv1.Subject{{
		APIGroup: rbacv1.GroupName,
		Kind:     rbacv1.UserKind,
		Name:     user,
	}}

	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Rules:      rules,
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Subjects:   subjects,
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     user,
		},
	}

	for _, obj := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
		})
	}

	Eventually(ctx, func(g Gomega) {
		review := &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user,
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Verb:        "patch",
					Resource:    "nodes",
					Subresource: "status",
				},
			},
		}
		g.Expect(env.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue())
	}).
		WithTimeout(timeout).
		Should(Succeed())

	config := rest.CopyConfig(env.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user}

	return config
}

// endValidationRequest records the phase and the results of the ValidationRequest, as the validation controller does.
func endValidationRequest(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	phase incidentv1alpha1.ValidationPhase,
	results ...incidentv1alpha1.ValidationResult,
) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		current := &incidentv1alpha1.ValidationRequest{}
		g.Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(validationRequest), current)).To(Succeed())
		current.Status.Phase = phase
		current.Status.Results = results
		g.Expect(env.Client.Status().Update(ctx, current)).To(Succeed())
	}).
		WithTimeout(timeout).
		Should(Succeed())
}

// testResult returns the result of the test dcgmTest on the node with the outcome.
func testResult(node *corev1.Node, outcome incidentv1alpha1.ValidationOutcome) incidentv1alpha1.ValidationResult {
	return incidentv1alpha1.ValidationResult{
		Target:  node.Name,
		Test:    dcgmTest,
		Outcome: outcome,
	}
}

// loadCriteria writes the criteria to a ReadinessConfiguration file, and loads it as the controller-manager does.
func loadCriteria(criteria ...incidentv1alpha1.ReadinessCriterion) *readiness.Criteria {
	GinkgoHelper()

	config := &incidentv1alpha1.ReadinessConfiguration{
		Spec: incidentv1alpha1.ReadinessConfigurationSpec{Criteria: criteria},
	}
	config.SetGroupVersionKind(incidentv1alpha1.GroupVersion.WithKind("ReadinessConfiguration"))

	data, err := yaml.Marshal(config)
	Expect(err).NotTo(HaveOccurred())

	path := filepath.Join(GinkgoT().TempDir(), "readiness.yaml")
	Expect(os.WriteFile(path, data, 0o600)).To(Succeed())

	loaded, err := readiness.Load(path)
	Expect(err).NotTo(HaveOccurred())

	return loaded
}

// gateOf returns the gate taints of the Node name, which has one or none.
func gateOf(ctx context.Context, g Gomega, name string) []corev1.Taint {
	node := &corev1.Node{}
	g.Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	var gates []corev1.Taint

	for _, taint := range node.Spec.Taints {
		if taintMatches(taint, &gate) {
			gates = append(gates, taint)
		}
	}

	return gates
}

// newNode returns the new Node name of spec: the gate taint, the label of the spec, and the labels.
func newNode(spec, name string, labels map[string]string) *corev1.Node {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   spec + "-" + name,
			Labels: map[string]string{specLabel: spec},
		},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{gate}},
	}
	maps.Copy(node.Labels, labels)

	return node
}

// createNode creates the new Node name of spec with the labels, and returns it.
func createNode(ctx context.Context, spec, name string, labels map[string]string) *corev1.Node {
	GinkgoHelper()

	node := newNode(spec, name, labels)
	Expect(env.Client.Create(ctx, node)).To(Succeed())

	return node
}

// createGPUResourceSlice creates a ResourceSlice of a GPU driver with one device on the Node name.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: createGPUResourceSlice
func createGPUResourceSlice(ctx context.Context, name string) {
	GinkgoHelper()

	resourceSlice := &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "slice-" + name},
		Spec: resourcev1.ResourceSliceSpec{
			Driver:   "gpu.nvidia.com",
			NodeName: &name,
			Pool:     resourcev1.ResourcePool{Name: name, ResourceSliceCount: 1},
			Devices:  []resourcev1.Device{{Name: "gpu-0"}},
		},
	}
	Expect(env.Client.Create(ctx, resourceSlice)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, resourceSlice))).To(Succeed())
	})
}

// updateNode reads the Node, changes it with change, and writes it, and reads it again after a conflict.
func updateNode(ctx context.Context, name string, change func(*corev1.Node)) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		node := &corev1.Node{}
		g.Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())
		change(node)
		g.Expect(env.Client.Update(ctx, node)).To(Succeed())
	}).
		WithTimeout(timeout).
		Should(Succeed())
}

// recreateNode deletes the Node of node, and creates node again with a new UID.
func recreateNode(ctx context.Context, node *corev1.Node) *corev1.Node {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, node)).To(Succeed())

	again := node.DeepCopy()
	again.ResourceVersion, again.UID = "", ""
	Expect(env.Client.Create(ctx, again)).To(Succeed())
	Expect(again.UID).NotTo(Equal(node.UID))

	return again
}

// validationRequestsOf returns the ValidationRequests that target the node.
func validationRequestsOf(ctx context.Context, g Gomega, nodeName string) []incidentv1alpha1.ValidationRequest {
	list := &incidentv1alpha1.ValidationRequestList{}
	g.Expect(env.Client.List(ctx, list)).To(Succeed())

	var found []incidentv1alpha1.ValidationRequest

	for _, validationRequest := range list.Items {
		if slices.Contains(validationRequest.TargetNodeNames(), nodeName) {
			found = append(found, validationRequest)
		}
	}

	return found
}

// expectValidationRequest waits until one ValidationRequest targets the nodes, and returns it.
func expectValidationRequest(ctx context.Context, nodes ...*corev1.Node) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	var nodeNames []string
	for _, node := range nodes {
		nodeNames = append(nodeNames, node.Name)
	}

	var validationRequest incidentv1alpha1.ValidationRequest

	Eventually(ctx, func(g Gomega) {
		for _, nodeName := range nodeNames {
			validationRequests := validationRequestsOf(ctx, g, nodeName)
			g.Expect(validationRequests).To(HaveLen(1), "the ValidationRequests of the Node %s", nodeName)
			g.Expect(validationRequests[0].TargetNodeNames()).To(ConsistOf(nodeNames))

			validationRequest = validationRequests[0]
		}
	}).
		WithTimeout(timeout).
		Should(Succeed())

	return &validationRequest
}

// expectNoValidationRequest checks that no ValidationRequest targets the nodes for the time quiet.
func expectNoValidationRequest(ctx context.Context, nodes ...*corev1.Node) {
	GinkgoHelper()

	Consistently(ctx, func(g Gomega) {
		for _, node := range nodes {
			g.Expect(validationRequestsOf(ctx, g, node.Name)).To(BeEmpty(), "the ValidationRequests of the Node %s", node.Name)
		}
	}).
		WithTimeout(quiet).
		Should(Succeed())
}

// ownerOf returns the owner reference of the node in its ValidationRequest: no controller and no block.
func ownerOf(node *corev1.Node) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: "v1",
		Kind:       "Node",
		Name:       node.Name,
		UID:        node.UID,
	}
}

// conditionOf returns the condition NewNodeValidated of the Node, or nil.
func conditionOf(ctx context.Context, g Gomega, name string) *corev1.NodeCondition {
	node := &corev1.Node{}
	g.Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	return newNodeCondition(node)
}

// expectCondition waits until the Node has NewNodeValidated of the ValidationRequest: Unknown with InProgress.
func expectCondition(ctx context.Context, node *corev1.Node, validationRequest *incidentv1alpha1.ValidationRequest) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		condition := conditionOf(ctx, g, node.Name)
		g.Expect(condition).To(And(
			HaveField("Status", corev1.ConditionUnknown),
			HaveField("Reason", incidentv1alpha1.ReasonInProgress),
			HaveField("Message", "Request "+validationRequest.Name+": new node validation requested"),
		))
	}).
		WithTimeout(timeout).
		Should(Succeed())
}

// deny makes the API server deny the requests of rule while expression is false, until allow; probe is one of them.
func deny(
	ctx context.Context,
	rule admissionregistrationv1.NamedRuleWithOperations,
	expression string,
	probe func(context.Context) error,
) (allow func()) {
	GinkgoHelper()

	name := specName()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: new(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{rule},
			},
			Validations: []admissionregistrationv1.Validation{{
				Expression: expression,
				Message:    "denied by the spec",
				Reason:     new(metav1.StatusReasonForbidden),
			}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}

	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	Expect(env.Client.Create(ctx, binding)).To(Succeed())
	Eventually(probe).
		WithContext(ctx).
		WithTimeout(timeout).
		Should(Satisfy(apierrors.IsForbidden))

	allowed := false
	lift := func(ctx context.Context) {
		if allowed {
			return
		}

		allowed = true

		Expect(env.Client.Delete(ctx, binding)).To(Succeed())
		Expect(env.Client.Delete(ctx, policy)).To(Succeed())
		Eventually(probe).
			WithContext(ctx).
			WithTimeout(timeout).
			Should(Succeed())
	}
	DeferCleanup(lift)

	return func() { lift(ctx) }
}
