package mvcc

import "sync"

// versions holds the mod and create revisions of the last known version of each key. A nil versions keeps none.
type versions struct {
	// mu guards keys.
	mu sync.Mutex

	// keys holds the last known version of each key.
	keys map[string]version
}

// version is one version of a key: its mod revision and its create revision.
type version struct {
	// mod is the mod revision of the version.
	mod int64

	// create is the create revision of the version.
	create int64
}

// record keeps the version of key at mod with its known create revision, unless the store knows a later version.
func (v *versions) record(key string, mod, create int64) {
	if v == nil || create <= 0 {
		return
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if known, ok := v.keys[key]; ok && known.mod > mod {
		return
	}

	if v.keys == nil {
		v.keys = map[string]version{}
	}

	v.keys[key] = version{mod: mod, create: create}
}

// forget removes key, unless the store knows a version after mod: after a delete, or a read that found no entry.
func (v *versions) forget(key string, mod int64) {
	if v == nil {
		return
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if known, ok := v.keys[key]; ok && known.mod <= mod {
		delete(v.keys, key)
	}
}

// prune removes the keys from start to end, with no later version, that a list at revision did not have.
func (v *versions) prune(revision int64, seen map[string]struct{}, start, end string) {
	if v == nil {
		return
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	for key, known := range v.keys {
		_, listed := seen[key]
		inRange := key >= start && key < end

		if !listed && known.mod <= revision && inRange {
			delete(v.keys, key)
		}
	}
}

// createRevision returns the create revision of the version of key at mod, or 0 for an unknown version.
func (v *versions) createRevision(key string, mod int64) int64 {
	if v == nil {
		return 0
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if known, ok := v.keys[key]; ok && known.mod == mod {
		return known.create
	}

	return 0
}
