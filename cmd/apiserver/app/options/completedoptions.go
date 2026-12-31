package options

// CompletedOptions is the ServerRunOptions after Complete.
type CompletedOptions struct {
	// Only this package can create the private pointer, so a CompletedOptions comes from Complete.
	*completedOptions
}
