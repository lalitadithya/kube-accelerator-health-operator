// Package events writes the Events of the reconciles of each controller, on the object of the reconcile.
//
// Each controller has a core/v1 recorder on its own client and ServiceAccount: [NewRecorder]. Two token buckets drop
// the Events over their constant limits: 5 `Warning` Events and 5 `Normal` Events a second. Thus the `Normal` Events
// never take the `Warning` budget. The aggregator keeps a hash of each message.
//
// [Wrap] writes the Events after the reconcile. An Event tells each new status or reason of a condition that the
// reconcile gave to stage.AddChange: `Warning` for the reason Failed, else `Normal`. A controller of objects with no
// condition of the pipeline writes only `Warning` Events. A `Warning` Event tells the error of the reconcile, but not a
// canceled context, a conflict or a gone object. A message is one line of at most 1,024 bytes.
//
// These Events have three accepted exceptions to the rules. An Event is a create or a patch, not a server-side apply.
// It has no owner reference: its TTL deletes it. A dropped Event shows no error: the status of the object, the log,
// the metrics and the trace keep the record.
package events
