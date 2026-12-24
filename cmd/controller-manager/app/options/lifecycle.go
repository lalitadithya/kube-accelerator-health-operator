package options

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// maxNewNodeBatchPeriod is the longest batch period of the new Nodes.
const maxNewNodeBatchPeriod = time.Hour

// LifecycleControllerOptions holds the options of the lifecycle controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type LifecycleControllerOptions struct {
	*config.LifecycleControllerConfiguration
}

// newLifecycleControllerOptions returns the defaults: 7 calls for each request at 700 QPS give 100 requests a second.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
func newLifecycleControllerOptions() *LifecycleControllerOptions {
	return &LifecycleControllerOptions{
		LifecycleControllerConfiguration: &config.LifecycleControllerConfiguration{
			Client:          config.ClientConfiguration{QPS: 700, Burst: 1400},
			TestCheckPeriod: time.Minute,
		},
	}
}

// AddFlags adds the flags of the lifecycle controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *LifecycleControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Lifecycle, &o.Client, nil)
	fs.StringVar(
		&o.TestNamespace,
		"test-namespace",
		o.TestNamespace,
		"Set the namespace of the validation test objects; in a pod, the default is the namespace of the pod.",
	)
	fs.DurationVar(
		&o.TestCheckPeriod,
		"test-check-period",
		o.TestCheckPeriod,
		"Set the time between two checks of a running validation test.",
	)
	fs.Var(
		taintVar{value: &o.NewNodeGateTaint},
		"new-node-gate-taint",
		"Set the gate taint of the new Nodes, which the kubelet sets at registration, as key=value:effect or "+
			"key:effect; the effect is NoSchedule or NoExecute.",
	)
	fs.DurationVar(
		&o.NewNodeBatchPeriod,
		"new-node-batch-period",
		o.NewNodeBatchPeriod,
		"Set the batch period of the new Nodes, from 0s to 1h; 0s gives each new Node a batch of its own.",
	)
	fs.StringVar(
		&o.ReadinessConfig,
		"readiness-config",
		o.ReadinessConfig,
		"Set the YAML file of the ReadinessConfiguration of the new Nodes.",
	)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
func (o *LifecycleControllerOptions) Validate() []error {
	errs := validateController(Lifecycle, o.Client, nil)

	if o.TestCheckPeriod <= 0 {
		errs = append(errs, fmt.Errorf("--test-check-period must be more than 0s, got %s", o.TestCheckPeriod))
	}

	if o.NewNodeBatchPeriod < 0 || o.NewNodeBatchPeriod > maxNewNodeBatchPeriod {
		errs = append(errs, fmt.Errorf(
			"--new-node-batch-period must be from 0s to %s, got %s",
			maxNewNodeBatchPeriod,
			o.NewNodeBatchPeriod,
		))
	}

	return errs
}

// taintVar is the value of a flag of one taint, in the form of the kubelet flag --register-with-taints.
// Kubernetes: pkg/util/flag/flags.go: RegisterWithTaintsVar
type taintVar struct {
	// value is the taint of the flag, or nil with no taint.
	value **corev1.Taint
}

// Set parses spec as key=value:effect or key:effect, with the effect NoSchedule or NoExecute, and "" as no taint.
// Kubernetes: pkg/util/flag/flags.go: RegisterWithTaintsVar.Set
func (t taintVar) Set(spec string) error {
	if len(spec) == 0 {
		*t.value = nil

		return nil
	}

	taint, err := parseTaint(spec)
	if err != nil {
		return fmt.Errorf("failed to parse the taint: %w", err)
	}

	*t.value = &taint

	return nil
}

// String returns the taint as key=value:effect, or "" with no taint.
// Kubernetes: pkg/util/flag/flags.go: RegisterWithTaintsVar.String
func (t taintVar) String() string {
	if t.value == nil || *t.value == nil {
		return ""
	}

	taint := *t.value

	return fmt.Sprintf("%s=%s:%s", taint.Key, taint.Value, taint.Effect)
}

// Type returns the type of the value of the flag.
// Kubernetes: pkg/util/flag/flags.go: RegisterWithTaintsVar.Type
func (t taintVar) Type() string {
	return "taint"
}

// parseTaint parses a taint of the form key=value:effect or key:effect, with the effect NoSchedule or NoExecute.
// Kubernetes: pkg/util/taints/taints.go: parseTaint
// Kubernetes: pkg/util/taints/taints.go: validateTaintEffect
func parseTaint(spec string) (corev1.Taint, error) {
	var taint corev1.Taint

	parts := strings.Split(spec, ":")
	if len(parts) != 2 {
		return taint, fmt.Errorf("invalid taint spec: %v", spec)
	}

	effect := corev1.TaintEffect(parts[1])
	if effect != corev1.TaintEffectNoSchedule && effect != corev1.TaintEffectNoExecute {
		return taint, fmt.Errorf("invalid taint effect: %v", effect)
	}

	partsKV := strings.Split(parts[0], "=")
	if len(partsKV) > 2 {
		return taint, fmt.Errorf("invalid taint spec: %v", spec)
	}

	if len(partsKV) == 2 {
		if errs := validation.IsValidLabelValue(partsKV[1]); len(errs) > 0 {
			return taint, fmt.Errorf("invalid taint spec: %v, %s", spec, strings.Join(errs, "; "))
		}

		taint.Value = partsKV[1]
	}

	if errs := validation.IsQualifiedName(partsKV[0]); len(errs) > 0 {
		return taint, fmt.Errorf("invalid taint spec: %v, %s", spec, strings.Join(errs, "; "))
	}

	taint.Key = partsKV[0]
	taint.Effect = effect

	return taint, nil
}
