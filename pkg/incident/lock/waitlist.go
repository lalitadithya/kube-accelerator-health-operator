package lock

import (
	"slices"
	"sync"
)

// waitList holds the controllers whose reconciles the lock of an Incident refused, until the unlock.
type waitList struct {
	// mu locks controllers.
	mu sync.Mutex
	// controllers are the names of the controllers, once each.
	controllers []string
}

// add records controller, once.
func (w *waitList) add(controller string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !slices.Contains(w.controllers, controller) {
		w.controllers = append(w.controllers, controller)
	}
}

// take returns the controllers, and leaves none.
func (w *waitList) take() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	controllers := w.controllers
	w.controllers = nil

	return controllers
}
