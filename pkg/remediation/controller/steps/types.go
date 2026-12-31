package steps

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// MaxTests is the most ValidationTests that one ValidationRequest runs.
const MaxTests = 16

// The attributes of the spans of the steps.
const (
	// actionKey is the attribute of the recovery action of a step.
	actionKey = attribute.Key("remediation.action")
	// requestKey is the attribute of the name of the request of a step.
	requestKey = attribute.Key("remediation.request")
)

// Step is one element of the ladder of an entity: a Remediate, a CoolOff, a Validate, an Escalate or a Fail.
type Step interface {
	// Execute runs the step for one reconcile, and returns where it stands.
	Execute(ctx context.Context) (Result, error)
	// Cancel reports whether the step can stop now: a started Remediate or Validate cannot stop until it ends.
	Cancel(ctx context.Context) (bool, error)
	// IsRunning reports whether the request of the step runs: a Remediate or a Validate that started and did not end.
	IsRunning(ctx context.Context) (bool, error)
}

// State is where a step stands after Execute.
type State int

// The states of a step.
const (
	// Running is a step that waits: for its request, for the end of its cool-down, or for the end of an escalation.
	Running State = iota
	// Succeeded is a step that ended with success.
	Succeeded
	// Failed is a step that ended with failure.
	Failed
)

// Result is where a step stands, the message of Remediated for it, the time to the next reconcile, and its requests.
type Result struct {
	// State is where the step stands.
	State State
	// Message says what a running step waits for, or why a step failed.
	Message string
	// RequeueAfter is the time to the end of a running cool-down, or zero.
	RequeueAfter time.Duration
	// Requests are the requests of a running Escalate, for the remediation status.
	Requests []incidentv1alpha1.StageRequest
}
