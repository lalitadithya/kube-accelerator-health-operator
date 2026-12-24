// Package robustness runs the storage layer on a database with failures, and checks the history of each run.
//
// A run starts two apiservers on a new MongoDB database or PostgreSQL schema. Each apiserver has its own client, store
// and watch cache. While writers and readers use them, the run injects failures: step-downs, pauses, restarts, killed
// change streams or connections, and abandoned transactions. The consistency checker of each watch cache runs during
// the failures, and a mismatch panics.
//
// The history records each operation with its times and its outcome: done, refused, unknown, or unsent. A reference
// watch gives the commits in the order of their revisions. A store watch resumes at its last revision, and lists again
// only after five started sessions with no event. A start that fails, as while PostgreSQL restarts, does not count.
//
// The revision witness checks the writes, watches, lists and consistent reads against the commits and their real-time
// order. A file of the folder can add a check to extraChecks in its init function, and README.md tells how to add a
// linearizability check.
//
// The specs of the checks need no database: each one changes one fact of a correct history, which the checks must find.
package robustness
