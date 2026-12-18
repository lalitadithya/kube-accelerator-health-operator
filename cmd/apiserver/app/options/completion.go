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

// Complete sets the defaults of ServerRunOptions that depend on the flags. It
// runs after cobra parses the flags. It applies the emulated version and the
// feature gates when the command has not done it yet.
func (s *ServerRunOptions) Complete(_ context.Context) (CompletedOptions, error) {
	if s == nil {
		return CompletedOptions{completedOptions: &completedOptions{}}, nil
	}

	if err := s.GenericServerRunOptions.Complete(); err != nil {
		return CompletedOptions{}, err
	}

	return CompletedOptions{
		completedOptions: &completedOptions{ServerRunOptions: s},
	}, nil
}
