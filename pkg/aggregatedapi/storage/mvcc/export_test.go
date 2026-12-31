package mvcc

// SetMaxScanned sets the most entries that a list with a selector of the store reads, for the specs of the package.
func SetMaxScanned(store *Store, entries int) {
	store.maxScanned = entries
}
