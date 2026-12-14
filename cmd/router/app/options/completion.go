package options

import (
	"context"
)

// completedOptions is a private wrapper that enforces a call of Complete() before Run can be invoked.
type completedOptions struct {
	*ServerRunOptions
}

// CompletedOptions is a ServerRunOptions that Complete has filled in.
type CompletedOptions struct {
	// Embed a private pointer that cannot be instantiated outside of this package.
	*completedOptions
}

// Complete sets the defaults of ServerRunOptions that depend on other options.
// It is called after the router flags are parsed. No option has such a
// default yet.
func (s *ServerRunOptions) Complete(_ context.Context) (CompletedOptions, error) {
	if s == nil {
		return CompletedOptions{completedOptions: &completedOptions{}}, nil
	}

	return CompletedOptions{
		completedOptions: &completedOptions{ServerRunOptions: s},
	}, nil
}
