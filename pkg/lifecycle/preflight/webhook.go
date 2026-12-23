package preflight

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
)

// Name is the name of the webhook in the logs.
const Name = "preflight"

// Path is the path of the webhook on the secure port of the apiserver.
const Path = "/preflight/mutate"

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
	// options are the settings of the reports of the checks.
	options Options
	// ca is the CA bundle of the entry template, which each CA copy holds.
	ca []byte
	// caHash is the SHA-256 hash of ca, in hexadecimal, in the annotation of each CA copy.
	caHash string
	// client writes the CA copies and the gang ConfigMaps, and reads the PodGroups, or is nil with no Preflight rule.
	client client.Client
	// configMaps is the cache of the metadata of the ConfigMaps of the webhook, or nil with no Preflight rule.
	configMaps ctrlcache.Cache
}

// Options are the settings of the reports of the checks, and the client configuration of the ConfigMaps.
type Options struct {
	// Address is the address of the incident gRPC API, as host:port, that each check gets.
	Address string
	// Audience is the audience of the pod token of each check: the audience of the incident gRPC API.
	Audience string
	// Config is the client configuration of the kube-apiserver for the writes, the reads and the cache of ConfigMaps.
	Config *rest.Config
}

// test is a ValidationTest as the webhook adds it to a pod: its Pod template, and its two glob lists.
type test struct {
	// name is the name of the ValidationTest.
	name string
	// template is the spec of the Pod template, with a name of its own for each volume.
	template corev1.PodSpec
	// envPatterns are the glob patterns of the names of the workload variables that the checks copy.
	envPatterns []string
	// volumeMountPatterns are the glob patterns of the names of the workload volume mounts that the checks copy.
	volumeMountPatterns []string
}

// NewWebhook returns the webhook of the Preflight rules, or an error that names each rule that it cannot run.
// NVSentinel: preflight/pkg/webhook/handler.go: NewHandler
func NewWebhook(ctx context.Context, policies *lifecyclepolicy.Policies,
	validationTests map[string]*v1alpha1.ValidationTest,
	template *admissionregistrationv1.MutatingWebhookConfiguration, options Options) (*Webhook, error) {
	rules := lifecyclepolicy.Rules(policies, v1alpha1.LifecycleTriggerPreflight)
	gangs, err := gang.NewDiscoverers(policies)
	w := &Webhook{policies: policies, tests: map[string]*test{}, gangs: gangs, options: options}
	errs := []error{err}

	for _, rule := range rules {
		errs = append(errs, w.addTests(rule, validationTests))
	}

	switch {
	case len(rules) == 0:
	case template == nil:
		errs = append(errs, errors.New("the Preflight rules need --preflight-webhook-template, the entry of the "+
			"webhook: with no entry, the kube-apiserver sends no pod to the webhook"))
	case len(template.Webhooks[0].ClientConfig.CABundle) == 0:
		errs = append(errs, errors.New("the Preflight rules need the CA bundle of the entry template: each check "+
			"checks the certificate of the incident gRPC API with a copy of it"))
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	if template != nil {
		w.configuration = configuration(template, rules)
		w.ca = template.Webhooks[0].ClientConfig.CABundle
		hash := sha256.Sum256(w.ca)
		w.caHash = hex.EncodeToString(hash[:])
	}

	if len(rules) > 0 {
		if w.client, w.configMaps, err = newClients(ctx, options.Config); err != nil {
			return nil, fmt.Errorf("failed to create the clients of the ConfigMaps: %w", err)
		}
	}

	klog.FromContext(ctx).Info("Read the Preflight rules", "rules", len(rules), "tests", len(w.tests),
		"gangs", len(w.gangs))

	return w, nil
}

// addTests prepares the tests of rule, and returns an error that names rule for each test that a check cannot run.
func (w *Webhook) addTests(rule lifecyclepolicy.Rule, validationTests map[string]*v1alpha1.ValidationTest) error {
	var errs []error

	checks := map[string]string{}

	for _, reference := range rule.Tests {
		t, err := w.prepareTest(validationTests, reference.Name)
		if err != nil {
			errs = append(errs, fmt.Errorf("the Preflight rule %s names the ValidationTest %s: %w", rule.Name,
				reference.Name, err))

			continue
		}

		for _, container := range t.template.Containers {
			if other, ok := checks[container.Name]; ok {
				errs = append(errs, fmt.Errorf("the Preflight rule %s has two checks with the name %s, of the "+
					"ValidationTests %s and %s", rule.Name, container.Name, other, t.name))

				continue
			}

			checks[container.Name] = t.name
		}
	}

	return errors.Join(errs...)
}

// prepareTest returns the test name of validationTests, and prepares it at its first use.
func (w *Webhook) prepareTest(validationTests map[string]*v1alpha1.ValidationTest, name string) (*test, error) {
	if t, ok := w.tests[name]; ok {
		return t, nil
	}

	validationTest, ok := validationTests[name]
	if !ok {
		return nil, errors.New("no test file has it")
	}

	t, err := newTest(validationTest)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare it: %w", err)
	}

	w.tests[name] = t

	return t, nil
}

// newTest returns the test of a ValidationTest with a Pod template, with a name of its own for each volume.
func newTest(validationTest *v1alpha1.ValidationTest) (*test, error) {
	spec := validationTest.Spec

	if spec.Plugin != "" {
		return nil, fmt.Errorf("it needs the plugin %s, but a check runs only the containers of a Pod template",
			spec.Plugin)
	}

	if spec.Template == nil {
		return nil, errors.New("it has no Pod template")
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
		return nil, fmt.Errorf("its Pod template sets spec.%s, but a check takes only spec.%s", strings.Join(fields,
			", spec."), strings.Join(templateFields, ", spec."))
	}

	if len(pod.Spec.Containers) == 0 {
		return nil, errors.New("its Pod template has no container")
	}

	renameVolumes(validationTest.Name, &pod.Spec)

	return &test{name: validationTest.Name, template: pod.Spec, envPatterns: spec.EnvPatterns,
		volumeMountPatterns: spec.VolumeMountPatterns}, nil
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

// Handler returns the HTTP handler, which denies a body that it cannot decode with status 200, unlike NVSentinel.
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

	patch, gangCtx, err := w.InjectInitContainers(klog.NewContext(ctx, logger), &pod)
	if err != nil {
		logger.Error(err, "Failed to inject init containers")

		return admission.Denied(fmt.Sprintf("failed to inject init containers: %v", err))
	}

	if patch == nil {
		logger.V(4).Info("No mutation needed")

		return admission.Allowed("")
	}

	if ptr.Deref(req.DryRun, false) {
		logger.V(4).Info("Skipped the writes of the gang ConfigMap and the CA copy for a dry run")
	} else if err := w.writeConfigMaps(klog.NewContext(ctx, logger), pod.Namespace, gangCtx); err != nil {
		logger.Error(err, "Failed to write the ConfigMaps of the checks")

		return admission.Denied(fmt.Sprintf("failed to write the ConfigMaps of the checks: %v", err))
	}

	patchBytes, err := json.Marshal(patch)
	if err != nil {
		logger.Error(err, "Failed to marshal patch")

		return admission.Errored(http.StatusInternalServerError, fmt.Errorf("failed to marshal patch: %w", err))
	}

	logger.V(2).Info("Mutating pod", "patchOps", len(patch))

	patchType := admissionv1.PatchTypeJSONPatch

	return admission.Response{AdmissionResponse: admissionv1.AdmissionResponse{Allowed: true, Patch: patchBytes,
		PatchType: &patchType}}
}
