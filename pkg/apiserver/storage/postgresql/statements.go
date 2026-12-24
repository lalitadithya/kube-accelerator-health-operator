package postgresql

import "strings"

// statements are the SQL of the reads and the writes of a driver, with the quoted names of the tables of its resource.
type statements struct {
	// readRevision reads the current revision.
	readRevision string

	// readEntry reads the current revision and the entry of a key.
	readEntry string

	// incrementRevision gives a write the next revision.
	incrementRevision string

	// createEntry creates an entry and its event.
	createEntry string

	// updateEntry updates an entry, and adds its event.
	updateEntry string

	// deleteEntry deletes an entry, and adds its event.
	deleteEntry string

	// deleteEvents deletes the expired events.
	deleteEvents string

	// readRevisions reads the current revision and the oldest kept event.
	readRevisions string

	// readRange reads the entries of a range at a revision.
	readRange string

	// countRange counts the entries of a range at a revision.
	countRange string

	// readEvents reads the current revision and the next events after a revision.
	readEvents string
}

// newStatements returns the statements, with the quoted names of names in the place of the names in braces.
func newStatements(names *strings.Replacer) statements {
	return statements{
		readRevision:      names.Replace(readRevision),
		readEntry:         names.Replace(readEntry),
		incrementRevision: names.Replace(incrementRevision),
		createEntry:       names.Replace(createEntry),
		updateEntry:       names.Replace(updateEntry),
		deleteEntry:       names.Replace(deleteEntry),
		deleteEvents:      names.Replace(deleteEvents),
		readRevisions:     names.Replace(readRevisions),
		readRange:         names.Replace(readRange),
		countRange:        names.Replace(countRange),
		readEvents:        names.Replace(readEvents),
	}
}
