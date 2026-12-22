// Package robustness runs the storage layer on a MongoDB replica set with failures, and checks the history of each run.
//
// A run starts two apiservers on a new database of a replica set of three containers. Each apiserver has its own
// client, driver, store and watch cache. While writers and readers use the apiservers, the run injects failures: a
// step-down, a paused primary, killed change streams, restarts, and a transaction that a dead process leaves. The
// consistency checker of each watch cache runs during the failures, and a mismatch panics.
//
// The history records each operation with its times and its outcome: done, refused, or unknown. A reference watch
// gives the commits in the order of their revisions.
//
// The revision witness checks the writes, the watches, the lists and the consistent reads against the commits, and the
// real-time order of the operations. Porcupine checks the writes and the consistent gets of each key, as the robustness
// tests of etcd do. A failure of porcupine with no error of the witness is a disagreement.
//
// The specs of the checks need no MongoDB: most specs change one fact of a correct history, and the checks must
// find that fact.
package robustness
