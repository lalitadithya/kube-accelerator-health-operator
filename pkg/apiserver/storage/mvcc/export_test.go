package mvcc

// VersionsLen returns the number of the keys in the versions of the store, for the specs of the package.
func VersionsLen(store *Store) int {
	if store.versions == nil {
		return 0
	}

	store.versions.mu.Lock()
	defer store.versions.mu.Unlock()

	return len(store.versions.keys)
}
