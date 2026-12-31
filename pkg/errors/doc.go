// Package errors holds the kinds of the errors of the repository. Only this package calls errors.New.
//
// Each other package wraps a kind with its own text, as fmt.Errorf("<text>: %w", sharederrors.ErrInvalid), and a
// caller tests the kind with errors.Is. Each file imports this package as sharederrors, so the standard package keeps
// the name errors.
//
// Most kinds are general, such as ErrInvalid or ErrNotFound. An error that callers branch on gets a kind of its own
// when a general kind joins it with an error of another result. For example, ErrNoNode and ErrDeleted give other
// labels in the metrics of the incident service. The revision errors of the storage give other API errors.
package errors
