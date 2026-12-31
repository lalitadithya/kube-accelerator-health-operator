package options

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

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
