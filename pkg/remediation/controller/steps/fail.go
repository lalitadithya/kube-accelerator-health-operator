package steps

import (
	"context"
)

// Fail is a step that cannot run, such as an entity with no ladder or a node-group recovery step: it fails at once.
type Fail struct {
	// Message names why the step cannot run.
	Message string
}

// Execute fails the step with the message.
func (s *Fail) Execute(context.Context) (Result, error) {
	return Result{State: Failed, Message: s.Message}, nil
}

// Cancel reports that a Fail starts nothing, so it can stop at any time.
func (s *Fail) Cancel(context.Context) (bool, error) {
	return true, nil
}

// IsActive reports that a Fail is never active: a Fail starts nothing.
func (s *Fail) IsActive(context.Context) (bool, error) {
	return false, nil
}
