package testenv

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/wait"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/controller-manager/pkg/clientbuilder"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// InstallRBAC creates the RBAC of the controller-manager in the chart, which helm renders, in Namespace.
func (e *Environment) InstallRBAC(ctx context.Context) error {
	err := e.installChart(
		ctx,
		"templates/controller-manager/serviceaccounts.yaml",
		"templates/controller-manager/rbac.yaml",
		"templates/metrics/rbac.yaml",
	)
	if err != nil {
		return fmt.Errorf("failed to install the RBAC of the controller-manager: %w", err)
	}

	return e.startManagerCredentials(ctx)
}

// InstallNodeAgentRBAC creates the RBAC of the node-agent in the chart, and returns the configuration of its account.
func (e *Environment) InstallNodeAgentRBAC(ctx context.Context) (*rest.Config, error) {
	err := e.installChart(ctx, "templates/node-agent/rbac.yaml", "templates/apiserver/reporter-roles.yaml")
	if err != nil {
		return nil, fmt.Errorf("failed to install the RBAC of the node-agent: %w", err)
	}

	return e.serviceAccountConfig(ctx, nodeAgentServiceAccount)
}

// installChart creates Namespace and the objects of the templates of the chart, which helm renders.
func (e *Environment) installChart(ctx context.Context, templates ...string) error {
	objects, err := e.render(ctx, templates)
	if err != nil {
		return fmt.Errorf("failed to render the chart: %w", err)
	}

	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: sharedtypes.ReleaseNamespace}}
	if err := e.Client.Create(ctx, namespace); err != nil {
		return fmt.Errorf("failed to create the namespace %s: %w", sharedtypes.ReleaseNamespace, err)
	}

	for _, object := range objects {
		if err := e.Client.Create(ctx, object); err != nil {
			return fmt.Errorf("failed to create the %s %s: %w", object.GetKind(), object.GetName(), err)
		}
	}

	for _, object := range objects {
		if object.GetKind() != sharedtypes.ClusterRoleKind {
			continue
		}

		if err := e.aggregate(ctx, object.GetName()); err != nil {
			return fmt.Errorf("failed to aggregate the ClusterRole %s: %w", object.GetName(), err)
		}
	}

	for _, object := range objects {
		if err := e.waitForBinding(ctx, object); err != nil {
			return fmt.Errorf("failed to wait for the %s %s: %w", object.GetKind(), object.GetName(), err)
		}
	}

	return nil
}

// render returns the objects of the templates of the chart, which helm renders, with the reaper of the reports.
func (e *Environment) render(ctx context.Context, templates []string) ([]*unstructured.Unstructured, error) {
	arguments := []string{"template", releaseName, e.chart, "--namespace", sharedtypes.ReleaseNamespace}

	for _, value := range chartValues {
		arguments = append(arguments, "--set", value)
	}

	for _, template := range templates {
		arguments = append(arguments, "--show-only", template)
	}

	//nolint:gosec // The arguments are constants and the folder of the chart of the repository, not an input of a user.
	command := exec.CommandContext(ctx, "helm", arguments...)
	command.Stderr = os.Stderr

	output, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("failed to run helm template: %w", err)
	}

	reader := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(output)))

	var objects []*unstructured.Unstructured

	for {
		document, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return objects, nil
			}

			return nil, fmt.Errorf("failed to read the output of helm: %w", err)
		}

		object := &unstructured.Unstructured{}
		if err := yaml.Unmarshal(document, &object.Object); err != nil {
			return nil, fmt.Errorf("failed to decode the output of helm: %w", err)
		}

		if len(object.Object) > 0 {
			objects = append(objects, object)
		}
	}
}

// aggregate sets the rules of the ClusterRole name with an aggregation rule to the rules of the roles that it selects.
// Kubernetes: pkg/controller/clusterroleaggregation/clusterroleaggregation_controller.go: syncClusterRole
func (e *Environment) aggregate(ctx context.Context, name string) error {
	aggregated := &rbacv1.ClusterRole{}
	if err := e.Client.Get(ctx, client.ObjectKey{Name: name}, aggregated); err != nil {
		return fmt.Errorf("failed to read the ClusterRole: %w", err)
	}

	if aggregated.AggregationRule == nil {
		return nil
	}

	clusterRoles := &rbacv1.ClusterRoleList{}
	if err := e.Client.List(ctx, clusterRoles); err != nil {
		return fmt.Errorf("failed to list the ClusterRoles: %w", err)
	}

	var rules []rbacv1.PolicyRule

	for _, labelSelector := range aggregated.AggregationRule.ClusterRoleSelectors {
		selector, err := metav1.LabelSelectorAsSelector(&labelSelector)
		if err != nil {
			return fmt.Errorf("failed to read a selector of the aggregation rule: %w", err)
		}

		for _, selected := range clusterRoles.Items {
			matches := selected.Name != name && selector.Matches(labels.Set(selected.Labels))
			if matches {
				rules = withRules(rules, selected.Rules)
			}
		}
	}

	aggregated.Rules = rules
	if err := e.Client.Update(ctx, aggregated); err != nil {
		return fmt.Errorf("failed to update the rules: %w", err)
	}

	return nil
}

// withRules returns rules with each rule of added that rules does not have yet.
func withRules(rules, added []rbacv1.PolicyRule) []rbacv1.PolicyRule {
	for _, rule := range added {
		known := slices.ContainsFunc(rules, func(other rbacv1.PolicyRule) bool {
			return equality.Semantic.DeepEqual(rule, other)
		})
		if !known {
			rules = append(rules, rule)
		}
	}

	return rules
}

// waitForBinding waits until the authorizer allows the first rule of the binding object to its ServiceAccounts.
func (e *Environment) waitForBinding(ctx context.Context, object *unstructured.Unstructured) error {
	var (
		namespace string
		roleRef   rbacv1.RoleRef
		subjects  []rbacv1.Subject
	)

	switch object.GetKind() {
	case clusterRoleBindingKind:
		binding := &rbacv1.ClusterRoleBinding{}
		if err := e.Client.Get(ctx, client.ObjectKeyFromObject(object), binding); err != nil {
			return fmt.Errorf("failed to read the binding: %w", err)
		}

		roleRef, subjects = binding.RoleRef, binding.Subjects
	case roleBindingKind:
		binding := &rbacv1.RoleBinding{}
		if err := e.Client.Get(ctx, client.ObjectKeyFromObject(object), binding); err != nil {
			return fmt.Errorf("failed to read the binding: %w", err)
		}

		namespace, roleRef, subjects = binding.Namespace, binding.RoleRef, binding.Subjects
	default:
		return nil
	}

	rules, err := e.rulesOf(ctx, namespace, roleRef)
	if err != nil {
		return fmt.Errorf("failed to read the rules of the %s %s: %w", roleRef.Kind, roleRef.Name, err)
	}

	if len(rules) == 0 {
		return nil
	}

	for _, subject := range subjects {
		review := &authorizationv1.SubjectAccessReview{Spec: reviewSpec(
			serviceaccount.MakeUsername(subject.Namespace, subject.Name),
			namespace,
			rules[0],
		)}

		err := wait.PollUntilContextTimeout(ctx, bindingPollInterval, bindingTimeout, true, e.allows(review))
		if err != nil {
			return fmt.Errorf("failed to wait for the rights of %s: %w", review.Spec.User, err)
		}
	}

	return nil
}

// rulesOf returns the rules of the role roleRef: a ClusterRole, or a Role of namespace.
func (e *Environment) rulesOf(
	ctx context.Context,
	namespace string,
	roleRef rbacv1.RoleRef,
) ([]rbacv1.PolicyRule, error) {
	if roleRef.Kind == sharedtypes.ClusterRoleKind {
		clusterRole := &rbacv1.ClusterRole{}
		if err := e.Client.Get(ctx, client.ObjectKey{Name: roleRef.Name}, clusterRole); err != nil {
			return nil, fmt.Errorf("failed to read the ClusterRole: %w", err)
		}

		return clusterRole.Rules, nil
	}

	role := &rbacv1.Role{}
	if err := e.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: roleRef.Name}, role); err != nil {
		return nil, fmt.Errorf("failed to read the Role: %w", err)
	}

	return role.Rules, nil
}

// reviewSpec returns the review of the first verb of rule for user, on its first resource or path, in namespace.
func reviewSpec(user, namespace string, rule rbacv1.PolicyRule) authorizationv1.SubjectAccessReviewSpec {
	if len(rule.NonResourceURLs) > 0 {
		return authorizationv1.SubjectAccessReviewSpec{
			User: user,
			NonResourceAttributes: &authorizationv1.NonResourceAttributes{
				Path: rule.NonResourceURLs[0],
				Verb: rule.Verbs[0],
			},
		}
	}

	resource, subresource, _ := strings.Cut(rule.Resources[0], "/")
	attributes := &authorizationv1.ResourceAttributes{
		Namespace:   namespace,
		Verb:        rule.Verbs[0],
		Group:       rule.APIGroups[0],
		Resource:    resource,
		Subresource: subresource,
	}

	if len(rule.ResourceNames) > 0 {
		attributes.Name = rule.ResourceNames[0]
	}

	return authorizationv1.SubjectAccessReviewSpec{User: user, ResourceAttributes: attributes}
}

// allows returns a condition that creates the SubjectAccessReview review, and is true when the authorizer allows it.
func (e *Environment) allows(review *authorizationv1.SubjectAccessReview) wait.ConditionWithContextFunc {
	return func(ctx context.Context) (bool, error) {
		created := review.DeepCopy()
		if err := e.Client.Create(ctx, created); err != nil {
			return false, fmt.Errorf("failed to create the SubjectAccessReview: %w", err)
		}

		return created.Status.Allowed, nil
	}
}

// serviceAccountConfig returns a configuration with a token of the ServiceAccount name of Namespace.
func (e *Environment) serviceAccountConfig(ctx context.Context, name string) (*rest.Config, error) {
	request := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To(int64(tokenSeconds))},
	}

	token, err := e.Clientset.CoreV1().
		ServiceAccounts(sharedtypes.ReleaseNamespace).
		CreateToken(ctx, name, request, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to create a token of the ServiceAccount %s: %w", name, err)
	}

	config := rest.AnonymousClientConfig(e.Config)
	config.BearerToken = token.Status.Token

	return config, nil
}

// startManagerCredentials sets ManagerConfig to a token of the controller-manager, and the client builder to it.
func (e *Environment) startManagerCredentials(ctx context.Context) error {
	managerConfig, err := e.serviceAccountConfig(ctx, managerServiceAccount)
	if err != nil {
		return fmt.Errorf("failed to get the configuration of the controller-manager: %w", err)
	}

	e.ManagerConfig = managerConfig

	managerClientset, err := kubernetes.NewForConfig(e.ManagerConfig)
	if err != nil {
		return fmt.Errorf("failed to create the clientset of the controller-manager: %w", err)
	}

	e.controllerClients = clientbuilder.NewDynamicClientBuilder(
		rest.AnonymousClientConfig(e.ManagerConfig),
		managerClientset.CoreV1(),
		sharedtypes.ReleaseNamespace,
	)

	return nil
}

// ControllerConfig returns the configuration of the ServiceAccount of a controller, such as quarantine-controller.
func (e *Environment) ControllerConfig(serviceAccount string) (*rest.Config, error) {
	config, err := e.controllerClients.Config(serviceAccount)
	if err != nil {
		return nil, fmt.Errorf("failed to get the configuration of the ServiceAccount %s: %w", serviceAccount, err)
	}

	return config, nil
}

// NewManager returns a manager with options and ManagerConfig, as the controller of serviceAccount sees it.
func (e *Environment) NewManager(options ctrl.Options, serviceAccount string) (*ControllerManager, error) {
	mgr, err := ctrl.NewManager(e.ManagerConfig, options)
	if err != nil {
		return nil, fmt.Errorf("failed to create the manager: %w", err)
	}

	config, err := e.ControllerConfig(serviceAccount)
	if err != nil {
		return nil, fmt.Errorf("failed to get the configuration of the controller: %w", err)
	}

	return newControllerManager(mgr, config, serviceAccount)
}
