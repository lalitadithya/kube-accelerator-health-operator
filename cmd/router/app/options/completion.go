package options

import (
	"context"
)

// completedOptions is a private wrapper. It makes sure that Complete runs
// before Run.
type completedOptions struct {
	*ServerRunOptions
}

// CompletedOptions is the ServerRunOptions after Complete.
type CompletedOptions struct {
	// Only this package can create the private pointer, so a CompletedOptions
	// comes from Complete.
	*completedOptions
}

// Complete sets the defaults of ServerRunOptions that depend on other options.
// It runs after cobra parses the flags. No option has such a default yet.
func (s *ServerRunOptions) Complete(_ context.Context) (CompletedOptions, error) {
	if s == nil {
		return CompletedOptions{completedOptions: &completedOptions{}}, nil
	}

	return CompletedOptions{
		completedOptions: &completedOptions{ServerRunOptions: s},
	}, nil
}
