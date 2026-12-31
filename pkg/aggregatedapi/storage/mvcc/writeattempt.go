package mvcc

import sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"

// writeAttempt is the object of an update or a delete: a suggestion of the caller, or the current object in the driver.
type writeAttempt struct {
	// state is the state of the object.
	state *objState

	// current tells that state is the current object in the driver, not a suggestion.
	current bool

	// read reads the current object in the driver.
	read func() (*objState, error)
}

// reread reads the current object in the driver.
func (a *writeAttempt) reread() error {
	state, err := a.read()
	if err != nil {
		return err
	}

	a.state = state
	a.current = true

	return nil
}

// confirm returns err of a check of the object, or ErrRetry when the check failed on a suggestion that changed since.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: store.conditionalDelete
func (a *writeAttempt) confirm(err error) error {
	if err == nil || a.current {
		return err
	}

	cachedRev := a.state.rev
	if readErr := a.reread(); readErr != nil {
		return readErr
	}

	if a.state.rev == cachedRev {
		return err
	}

	return sharederrors.ErrRetry
}
