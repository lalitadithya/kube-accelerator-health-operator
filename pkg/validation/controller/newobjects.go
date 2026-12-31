package controller

import (
	"sync"
	"time"
)

// newObjects holds the test objects that the reconciles created, until a read finds them in the cache.
type newObjects struct {
	// mu locks created.
	mu sync.Mutex
	// created holds the time of the create of each test object, by name.
	created map[string]time.Time
}

// add records the create of the test object name, and forgets each object that the cache lacks past cacheLagLimit.
func (n *newObjects) add(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	now := time.Now()

	for createdName, created := range n.created {
		if now.Sub(created) > cacheLagLimit {
			delete(n.created, createdName)
		}
	}

	n.created[name] = now
}

// found records that the cache has the test object name.
func (n *newObjects) found(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	delete(n.created, name)
}

// notCachedYet reports whether a reconcile created the object name within cacheLagLimit, and the cache lacked it since.
func (n *newObjects) notCachedYet(name string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	created, isNew := n.created[name]

	return isNew && time.Since(created) <= cacheLagLimit
}
