// Package groupcommit commits the writes of one resource of a process in groups, one transaction for each group.
//
// A driver gives each write to its Committer. The Committer takes the queued writes in order, up to MaxWrites writes
// and MaxBytes bytes of values, with no wait to fill a group: the next group starts when the last one ends. A group
// ends at the earliest deadline of its writes.
//
// The Writer of the driver reads the stored entries of the keys in its transaction. Check checks each write in queue
// order, against the stored entry and the earlier writes of the group. Each write gets its result after the commit:
// its revision, or mvcc.ErrConflict. A driver that reads committed entries under a lock gives the refusals of the
// stored entries at once. A refusal of an earlier write waits for the commit, because a failed commit cancels that
// write. When a group fails, each write gets the error, also when the outcome of the commit is unknown.
//
// When Shutdown closes, the Committer commits for ShutdownDelay more. Then each queued write and each new write gets
// ErrStopping, a 503 that tells the client to try again.
package groupcommit
