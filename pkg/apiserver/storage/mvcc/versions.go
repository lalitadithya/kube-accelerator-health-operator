package mvcc

import "sync"

// versions holds, by key, the mod revision and the create revision of the last version of each key. The store records
// the versions that it reads at the current revision, writes and watches. A suggestion of the watch cache for an
// update or a delete has a mod revision, but no create revision. versions then gives the create revision of that
// version to the driver, which can write with no read of its own (see Previous).
//
// A mod revision names one version of one key: two writes never share a revision. Thus the create revision of a known
// mod revision is exact. A driver that uses it also compares it.
//
// A delete that the store does or watches removes its key, and so does a read that finds no entry. Another apiserver
// can delete a key while the watch of this store is down. That key stays until the next list of the whole resource,
// in one page or in pages (see prune). The watch cache makes such a list after each error of its watch. A read of an
// older revision records nothing: a delete after that revision can have removed its key.
type versions struct {
	mu   sync.Mutex
	keys map[string]version
}

// version is one version of a key: its mod revision and its create revision.
type version struct {
	mod, create int64
}

// record keeps the create revision of the version of key at mod, unless the store knows a later version of key. It
// keeps nothing for an unknown create revision.
func (v *versions) record(key string, mod, create int64) {
	if create <= 0 {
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

// forget removes key when the store knows no version of key after mod: after a delete at mod, or after a read at mod
// that found no entry.
func (v *versions) forget(key string, mod int64) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if known, ok := v.keys[key]; ok && known.mod <= mod {
		delete(v.keys, key)
	}
}

// prune removes the keys from start to end that a list of the resource at revision did not have. A list reads all the
// keys in that range. It keeps a key when the store knows a later version of it. Each page of a list in pages prunes
// in its own keys, at the revision of the list. Thus the pages of a list of any size remove each deleted key.
func (v *versions) prune(revision int64, seen map[string]struct{}, start, end string) {
	v.mu.Lock()
	defer v.mu.Unlock()

	for key, known := range v.keys {
		if _, ok := seen[key]; !ok && known.mod <= revision && key >= start && key < end {
			delete(v.keys, key)
		}
	}
}

// createRevision returns the create revision of the version of key at mod, or 0 when the store does not know that
// version.
func (v *versions) createRevision(key string, mod int64) int64 {
	v.mu.Lock()
	defer v.mu.Unlock()

	if known, ok := v.keys[key]; ok && known.mod == mod {
		return known.create
	}

	return 0
}
