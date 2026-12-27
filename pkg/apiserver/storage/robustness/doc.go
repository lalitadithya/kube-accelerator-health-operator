// Package robustness runs the storage layer on a database with failures, and checks the history of each run.
//
// A run starts two apiservers on a new MongoDB database or PostgreSQL schema. Each apiserver has its own client, store
// and watch cache. While writers and readers use them, the run injects failures: step-downs, pauses, restarts, killed
// change streams or connections, and abandoned transactions. A MongoDB run with the lock in Valkey stops and
// pauses Valkey. The checker of each watch cache panics at a mismatch. The run checks each cache each second, and
// after a 410 inside a group.
//
// The history records each operation with its times and its outcome: done, refused, unknown, or unsent. A reference
// watch gives the commits in revision order. A store watch resumes at its last revision, and lists again only after
// five started sessions with no event. A failed start, as while PostgreSQL restarts, does not count.
//
// The revision witness checks the writes, watches, lists and consistent reads against the commits and their real-time
// order. README.md tells how to add porcupine to extraChecks.
//
// The specs of the checks need no database: each one changes one fact of a correct history, which the checks must find.
package robustness
