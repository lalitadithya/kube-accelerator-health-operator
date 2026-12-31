package options

import (
	"fmt"
	"strings"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// NewNodeControllerOptions holds the options of the newnode controller.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type NewNodeControllerOptions struct {
	*config.NewNodeControllerConfiguration
}

// newNewNodeControllerOptions returns the defaults: 2 calls for each new Node at 200 QPS give 100 new Nodes a second.
func newNewNodeControllerOptions() *NewNodeControllerOptions {
	return &NewNodeControllerOptions{
		NewNodeControllerConfiguration: &config.NewNodeControllerConfiguration{
			Client: config.ClientConfiguration{QPS: 200, Burst: 400},
		},
	}
}

// AddFlags adds the flags of the newnode controller to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *NewNodeControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, sharedtypes.NewNodeController, &o.Client, nil)
	fs.Var(
		taintVar{value: &o.GateTaint},
		"new-node-gate-taint",
		"Set the gate taint of the new Nodes, which the kubelet sets at registration, as key=value:effect or "+
			"key:effect; the effect is NoSchedule or NoExecute.",
	)
	fs.DurationVar(
		&o.BatchPeriod,
		"new-node-batch-period",
		o.BatchPeriod,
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
func (o *NewNodeControllerOptions) Validate() []error {
	errs := validateController(sharedtypes.NewNodeController, o.Client, nil)

	if o.BatchPeriod < 0 || o.BatchPeriod > maxNewNodeBatchPeriod {
		errs = append(errs, fmt.Errorf(
			"--new-node-batch-period must be from 0s to %s, got %s",
			maxNewNodeBatchPeriod,
			o.BatchPeriod,
		))
	}

	return errs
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
