package mvcc

// VersionsLen returns the number of the keys in the versions of the store, for the specs of the package.
func VersionsLen(s *Store) int {
	s.versions.mu.Lock()
	defer s.versions.mu.Unlock()

	return len(s.versions.keys)
}
