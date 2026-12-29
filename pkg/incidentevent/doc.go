// Package incidentevent writes the Events of the passes of the five controllers that reconcile Incidents, on the
// Incident: quarantine, drainer, logcollector, remediation and incident.
//
// Each of these controllers has a core/v1 recorder on its own client and ServiceAccount: [NewRecorder]. Two token
// buckets drop the Events over their limits: [WarningLimit] `Warning` Events a second, and a flag of the controller for
// the `Normal` Events. Thus the `Normal` Events never take the `Warning` budget. The aggregator keeps a hash of each
// message.
//
// [Wrap] writes the Events after the pass. An Event tells each new status or reason of a condition that stage.Record
// wrote, with a fixed reason for each change: `Warning` for the reason Failed, else `Normal`. A `Warning` Event tells
// the error of the pass, but not a canceled context, a conflict or a gone Incident. A message is one line of at most
// 1,024 bytes.
//
// These Events have three accepted exceptions to the rules. An Event is a create or a patch, not a server-side apply.
// It has no owner reference: its TTL deletes it. A dropped Event shows no error: the status of the Incident, the log,
// the metrics and the trace keep the record.
package incidentevent
