package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/preflight/gang"
)

// templateFields are the fields of the spec of a Pod template that a check takes.
var templateFields = []string{"containers", "volumes", "imagePullSecrets"}

// Webhook adds the checks of the Preflight rules of the LifecyclePolicies to the pods of the workloads.
// NVSentinel: preflight/pkg/webhook/handler.go: Handler
type Webhook struct {
	// policies are the LifecyclePolicies that the apiserver read at its start.
	policies *lifecyclepolicy.Policies
	// tests are the ValidationTests of the Preflight rules, by name, as the webhook adds them to a pod.
	tests map[string]*test
	// gangs are the gang discoveries of the Preflight rules, by the name of the rule.
	gangs map[string]*gang.Discoverer
	// configuration is the webhook configuration that the apiserver applies at its start, or nil with no template.
	configuration *admissionregistrationv1.MutatingWebhookConfiguration
	// socket is the unix socket of the incident relay of the node-agent, which each check gets.
	socket string
}

// NewWebhook returns the webhook of the Preflight rules for the relay socket, or an error that names each bad rule.
// NVSentinel: preflight/pkg/webhook/handler.go: NewHandler
func NewWebhook(
	ctx context.Context,
	policies *lifecyclepolicy.Policies,
	validationTests map[string]*incidentv1alpha1.ValidationTest,
	template *admissionregistrationv1.MutatingWebhookConfiguration,
	socket string,
) (*Webhook, error) {
	rules := lifecyclepolicy.Rules(policies, incidentv1alpha1.LifecycleTriggerPreflight)
	gangs, err := gang.NewDiscoverers(policies)
	webhook := &Webhook{
		policies: policies,
		tests:    map[string]*test{},
		gangs:    gangs,
		socket:   socket,
	}
	errs := []error{err}

	for _, rule := range rules {
		errs = append(errs, webhook.addTests(rule, validationTests))
	}

	switch {
	case len(rules) == 0:
	case template == nil:
		errs = append(errs, fmt.Errorf("the Preflight rules need --preflight-webhook-template: %w", sharederrors.ErrInvalid))
	case len(template.Webhooks[0].ClientConfig.CABundle) == 0:
		errs = append(errs, fmt.Errorf(
			"the Preflight rules need the CA bundle of the entry template: %w",
			sharederrors.ErrInvalid,
		))
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	if template != nil {
		webhook.configuration = configuration(template, rules)
	}

	klog.FromContext(ctx).Info("Read the Preflight rules",
		"rules", len(rules),
		"tests", len(webhook.tests),
		"gangs", len(webhook.gangs))

	return webhook, nil
}

// addTests prepares the tests of rule, and returns an error that names rule for each test that a check cannot run.
func (w *Webhook) addTests(
	rule lifecyclepolicy.Rule,
	validationTests map[string]*incidentv1alpha1.ValidationTest,
) error {
	var errs []error

	checks := map[string]string{}

	for _, reference := range rule.Tests {
		preparedTest, err := w.prepareTest(validationTests, reference.Name)
		if err != nil {
			errs = append(errs, fmt.Errorf(
				"the Preflight rule %s names the ValidationTest %s: %w",
				rule.Name,
				reference.Name,
				err,
			))

			continue
		}

		for _, container := range preparedTest.template.Containers {
			if other, ok := checks[container.Name]; ok {
				errs = append(errs, fmt.Errorf(
					"the Preflight rule %s has two checks with the name %s, of the ValidationTests %s and %s",
					rule.Name,
					container.Name,
					other,
					preparedTest.name,
				))

				continue
			}

			checks[container.Name] = preparedTest.name
		}
	}

	return errors.Join(errs...)
}

// prepareTest returns the test name of validationTests, and prepares it at its first use.
func (w *Webhook) prepareTest(validationTests map[string]*incidentv1alpha1.ValidationTest, name string) (*test, error) {
	if prepared, ok := w.tests[name]; ok {
		return prepared, nil
	}

	validationTest, ok := validationTests[name]
	if !ok {
		return nil, fmt.Errorf("no test file has it: %w", sharederrors.ErrNotFound)
	}

	prepared, err := newTest(validationTest)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare it: %w", err)
	}

	w.tests[name] = prepared

	return prepared, nil
}

// checkContainers returns an error for each container name, empty image or variable name that the API server refuses.
func checkContainers(containers []corev1.Container) error {
	var errs []error

	for _, container := range containers {
		for _, message := range validation.IsDNS1123Label(container.Name) {
			errs = append(errs, fmt.Errorf("the container %q has a name that is not valid: %s", container.Name, message))
		}

		if container.Image == "" {
			errs = append(errs, fmt.Errorf("the container %q has no image: %w", container.Name, sharederrors.ErrInvalid))
		}

		for _, variable := range container.Env {
			for _, message := range validation.IsRelaxedEnvVarName(variable.Name) {
				errs = append(errs, fmt.Errorf(
					"the container %q has the variable %q, whose name is not valid: %s",
					container.Name,
					variable.Name,
					message,
				))
			}
		}
	}

	return errors.Join(errs...)
}

// newTest returns the test of a ValidationTest with a Pod template, with a name of its own for each volume.
func newTest(validationTest *incidentv1alpha1.ValidationTest) (*test, error) {
	spec := validationTest.Spec

	if spec.Plugin != "" {
		return nil, fmt.Errorf("it needs the plugin %s, but a check runs only the containers of a Pod template", spec.Plugin)
	}

	if spec.Template == nil {
		return nil, fmt.Errorf("it has no Pod template: %w", sharederrors.ErrInvalid)
	}

	pod := &corev1.Pod{}
	if err := json.Unmarshal(spec.Template.Raw, pod); err != nil {
		return nil, fmt.Errorf("failed to decode the template: %w", err)
	}

	if gvk := pod.GroupVersionKind(); gvk != corev1.SchemeGroupVersion.WithKind("Pod") {
		return nil, fmt.Errorf("its template is a %s, not a v1 Pod", gvk.Kind)
	}

	fields, err := otherFields(pod.Spec)
	if err != nil {
		return nil, fmt.Errorf("failed to read the fields of the Pod template: %w", err)
	}

	if len(fields) > 0 {
		setFields := strings.Join(fields, ", spec.")
		takenFields := strings.Join(templateFields, ", spec.")

		return nil, fmt.Errorf("its Pod template sets spec.%s, but a check takes only spec.%s", setFields, takenFields)
	}

	if len(pod.Spec.Containers) == 0 {
		return nil, fmt.Errorf("its Pod template has no container: %w", sharederrors.ErrInvalid)
	}

	if err := checkContainers(pod.Spec.Containers); err != nil {
		return nil, fmt.Errorf("failed to check the containers of its Pod template: %w", err)
	}

	renameVolumes(validationTest.Name, &pod.Spec)

	return &test{
		name:                validationTest.Name,
		template:            pod.Spec,
		envPatterns:         spec.EnvPatterns,
		volumeMountPatterns: spec.VolumeMountPatterns,
	}, nil
}

// otherFields returns the JSON names of the fields of spec, other than the templateFields, that the template sets.
func otherFields(spec corev1.PodSpec) ([]string, error) {
	spec.Containers, spec.Volumes, spec.ImagePullSecrets = nil, nil, nil

	data, err := json.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the spec: %w", err)
	}

	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, fmt.Errorf("failed to decode the spec: %w", err)
	}

	for _, name := range templateFields {
		delete(fields, name)
	}

	return slices.Sorted(maps.Keys(fields)), nil
}

// Configuration returns the webhook configuration that the apiserver applies at its start, or nil with no template.
func (w *Webhook) Configuration() *admissionregistrationv1.MutatingWebhookConfiguration {
	return w.configuration
}

// Handler returns the HTTP handler, which denies a body that it cannot decode with status 200.
func (w *Webhook) Handler() http.Handler {
	return &admission.Webhook{Handler: w}
}

// Handle adds the checks of the top Preflight rule that matches the pod of req, or refuses the pod with the cause.
// NVSentinel: preflight/pkg/webhook/handler.go: Handler.mutate
func (w *Webhook) Handle(ctx context.Context, req admission.Request) admission.Response {
	logger := klog.FromContext(ctx).WithValues("webhook", Name, "namespace", req.Namespace, "name", req.Name)
	logger.V(4).Info("Processing admission request", "operation", req.Operation)

	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		logger.Error(err, "Failed to unmarshal pod")

		return admission.Errored(http.StatusBadRequest, fmt.Errorf("failed to unmarshal pod: %w", err))
	}

	if pod.Namespace == "" {
		pod.Namespace = req.Namespace
	}

	patch, err := w.InjectInitContainers(klog.NewContext(ctx, logger), &pod)
	if err != nil {
		logger.Error(err, "Failed to inject init containers")

		return admission.Denied(fmt.Sprintf("failed to inject init containers: %v", err))
	}

	if patch == nil {
		logger.V(4).Info("No mutation needed")

		return admission.Allowed("")
	}

	patchBytes, err := json.Marshal(patch)
	if err != nil {
		logger.Error(err, "Failed to marshal patch")

		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("failed to marshal patch: %w", err))
	}

	logger.V(2).Info("Mutating pod", "patchOps", len(patch))

	patchType := admissionv1.PatchTypeJSONPatch

	return admission.Response{
		AdmissionResponse: admissionv1.AdmissionResponse{
			Allowed:   true,
			Patch:     patchBytes,
			PatchType: &patchType,
		},
	}
}
