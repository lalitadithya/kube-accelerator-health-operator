package preflight

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// FieldManager is the field manager of the writes of the entry, the same for each apiserver replica.
const FieldManager = "preflight-webhook"

// The match conditions that the apiserver adds to the entry of its template.
const (
	// NamespacesCondition is the name of the match condition of the namespaces of the Preflight rules.
	NamespacesCondition = "preflight-namespaces"
	// DevicesCondition is the name of the match condition of a pod with an extended resource or a resource claim.
	DevicesCondition = "preflight-devices"
	// DevicesExpression is the CEL expression of DevicesCondition: the test of devicePodResources on the pod.
	DevicesExpression = "object.spec.containers.exists(c, has(c.resources) && " +
		"((has(c.resources.limits) && c.resources.limits.exists(r, " + extendedResource + ")) || " +
		"(has(c.resources.requests) && c.resources.requests.exists(r, " + extendedResource + ")))) || " +
		"(has(object.spec.resourceClaims) && size(object.spec.resourceClaims) > 0)"
	// extendedResource is the CEL test of isExtendedResourceName on the resource name r.
	extendedResource = "r.contains('/') && !r.contains('kubernetes.io/') && !r.startsWith('requests.')"
)

// The waits between two writes of the entry.
const (
	// firstRetry is the wait after the first failure.
	firstRetry = time.Second
	// maxRetry is the longest wait.
	maxRetry = time.Minute
)

// templateCodecs decode the entry template, and refuse a field that a MutatingWebhookConfiguration does not have.
var templateCodecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	utilruntime.Must(admissionregistrationv1.AddToScheme(scheme))

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// ReadTemplate decodes strictly the entry template of the file path: a MutatingWebhookConfiguration with one webhook.
func ReadTemplate(path string) (*admissionregistrationv1.MutatingWebhookConfiguration, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the entry template: %w", err)
	}

	obj, _, err := templateCodecs.UniversalDeserializer().Decode(data, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the entry template %s: %w", path, err)
	}

	template, ok := obj.(*admissionregistrationv1.MutatingWebhookConfiguration)
	if !ok {
		return nil, fmt.Errorf("the entry template %s has a %T, not a MutatingWebhookConfiguration", path, obj)
	}

	if template.Name == "" || len(template.Webhooks) != 1 {
		return nil, fmt.Errorf(
			"the entry template %s must have a name and one webhook, but it has the name %q and %d webhooks",
			path,
			template.Name,
			len(template.Webhooks),
		)
	}

	return template, nil
}

// configuration returns the configuration of template with the match conditions of the rules, or no webhook with none.
func configuration(
	template *admissionregistrationv1.MutatingWebhookConfiguration,
	rules []lifecyclepolicy.Rule,
) *admissionregistrationv1.MutatingWebhookConfiguration {
	webhookConfiguration := &admissionregistrationv1.MutatingWebhookConfiguration{
		TypeMeta: metav1.TypeMeta{
			APIVersion: admissionregistrationv1.SchemeGroupVersion.String(),
			Kind:       "MutatingWebhookConfiguration",
		},
		ObjectMeta: metav1.ObjectMeta{Name: template.Name},
	}

	if len(rules) == 0 {
		return webhookConfiguration
	}

	namespaces := admissionregistrationv1.MatchCondition{
		Name:       NamespacesCondition,
		Expression: "request.namespace.matches(" + strconv.Quote(namespacesRegexp(rules)) + ")",
	}
	devices := admissionregistrationv1.MatchCondition{Name: DevicesCondition, Expression: DevicesExpression}

	webhook := template.Webhooks[0].DeepCopy()
	webhook.MatchConditions = append(webhook.MatchConditions, namespaces, devices)
	webhookConfiguration.Webhooks = []admissionregistrationv1.MutatingWebhook{*webhook}

	return webhookConfiguration
}

// namespacesRegexp returns the regular expression of the namespace globs of the rules, or of each namespace.
func namespacesRegexp(rules []lifecyclepolicy.Rule) string {
	var expressions []string

	for _, rule := range rules {
		globs := namespaceGlobs(rule.Match)
		if len(globs) == 0 {
			return "^.*$"
		}

		for _, glob := range globs {
			expressions = append(expressions, ruleset.NamespaceRegexp(glob))
		}
	}

	slices.Sort(expressions)

	return "^(?:" + strings.Join(slices.Compact(expressions), "|") + ")$"
}

// namespaceGlobs returns the namespace globs of match, or none when match can select a pod of each namespace.
func namespaceGlobs(match incidentv1alpha1.Match) []string {
	var globs []string

	if len(match.All) > 0 {
		for _, rule := range match.All {
			if rule.Namespace != "" {
				globs = append(globs, rule.Namespace)
			}
		}

		return globs
	}

	for _, rule := range match.Any {
		if rule.Namespace == "" {
			return nil
		}

		globs = append(globs, rule.Namespace)
	}

	return globs
}

// ApplyConfiguration applies configuration with server-side apply until a write succeeds, and reports a success.
func ApplyConfiguration(
	ctx context.Context,
	kubeClient client.Client,
	configuration *admissionregistrationv1.MutatingWebhookConfiguration,
) bool {
	logger := klog.FromContext(ctx).WithValues("webhook", Name, "configuration", configuration.Name)
	backoff := wait.Backoff{
		Duration: firstRetry,
		Factor:   2,
		Jitter:   0.1,
		Steps:    math.MaxInt32,
		Cap:      maxRetry,
	}

	err := backoff.DelayFunc().Until(ctx, true, false, func(ctx context.Context) (bool, error) {
		if err := apply(ctx, kubeClient, configuration); err != nil {
			logger.Error(err, "Failed to write the entry of the webhook, and tries again")

			return false, nil
		}

		logger.Info("Wrote the entry of the webhook", "webhooks", len(configuration.Webhooks))

		return true, nil
	})
	if err != nil {
		logger.Info("Stopped the writes of the entry of the webhook", "err", err)

		return false
	}

	return true
}

// apply writes the fields of obj, an object with its kind, with server-side apply, with force, as FieldManager.
func apply(ctx context.Context, kubeClient client.Client, obj client.Object) error {
	kind := obj.GetObjectKind().GroupVersionKind().Kind

	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return fmt.Errorf("failed to convert the %s %s: %w", kind, obj.GetName(), err)
	}

	fields := &unstructured.Unstructured{Object: content}
	unstructured.RemoveNestedField(fields.Object, "metadata", "creationTimestamp")

	applyConfiguration := client.ApplyConfigurationFromUnstructured(fields)

	err = kubeClient.Apply(ctx, applyConfiguration, client.FieldOwner(FieldManager), client.ForceOwnership)
	if err != nil {
		return fmt.Errorf("failed to apply the %s %s: %w", kind, obj.GetName(), err)
	}

	return nil
}
