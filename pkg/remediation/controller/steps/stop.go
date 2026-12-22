package steps

import (
	"context"
)

// Stop is the step of a rung that is wider than the failure of the plan: when the walk gets to it, the plan stops.
type Stop struct {
	// Message names the step, its scope and the failure.
	Message string
}

// Execute stops the plan: the step acts on a scope wider than the failure of the plan.
func (s *Stop) Execute(context.Context) (Result, error) {
	return Result{State: Stopped, Message: s.Message}, nil
}

// Cancel reports that a Stop starts nothing, so it can stop at any time.
func (s *Stop) Cancel(context.Context) (bool, error) {
	return true, nil
}

// IsActive reports that a Stop is never active: a Stop starts nothing.
func (s *Stop) IsActive(context.Context) (bool, error) {
	return false, nil
}
