// Package failevent writes one `Warning` Event on the Incident of each failed pass of the five controllers that
// reconcile Incidents: quarantine, drainer, logcollector, remediation and incident.
//
// Each of these controllers has a core/v1 recorder of its own, on its own client and ServiceAccount, not the recorder
// of the manager: [NewRecorder]. A token bucket in front of the recorder lets through at most [Limit] Events a second.
// The aggregator of the recorder keeps a hash in place of each message. [Wrap] writes the Event after the pass, with a
// fixed reason for each controller and the error on one line, cut at 1,024 bytes. It writes no Event for a canceled
// context, such as at shutdown, for a conflict, or for an Incident that is gone.
//
// These Events have three accepted exceptions to the rules. An Event is a create or a patch, not a server-side apply.
// It has no owner reference: its TTL deletes it. A dropped Event shows no error, but the error of the pass stays in the
// log, the metrics and the trace.
package failevent
