package service

import (
	"time"
)

// defaultHistoryWait is the longest time that a call waits for its history after the write of its Incident.
const defaultHistoryWait = time.Second

// managerPrefix starts the field manager of the impacts of an agent on one entity in one entry type.
const managerPrefix = "agent-"

// The reasons of a lost IncidentReport, in the metric lostReports.
const (
	// lostCancelled is a report that a cancel of the call by the client stopped.
	lostCancelled = "cancelled"
	// lostLate is a report that the call stopped: the history did not end in historyWait after the write.
	lostLate = "late"
	// lostFailed is a report whose create failed.
	lostFailed = "failed"
)

// The results of the write of the Incident of a node, in the metric incidentWrites.
const (
	// writeCreated is a write that created the Incident.
	writeCreated = "created"
	// writeUpdated is a write that updated the Incident.
	writeUpdated = "updated"
	// writeUnchanged is a write that changed nothing.
	writeUnchanged = "unchanged"
	// writeNoNode is a write for a Node that does not exist.
	writeNoNode = "no_node"
	// writeEarlierNode is a write to the Incident of an earlier Node with the same name.
	writeEarlierNode = "earlier_node"
	// writeDeleted is a write for a deleted Incident, which waits for its finalizers.
	writeDeleted = "deleted"
	// writeInvalid is a write of an Incident that the check of the service or the validation of the API refuses.
	writeInvalid = "invalid"
	// writeFailed is a write that failed with another error.
	writeFailed = "error"
)

// WriteSpanName is the name of the span of a write of an Incident, which the root sampler always samples.
const WriteSpanName = "incidentservice.write"

// tracerName is the name of the tracer of the service.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/service"

// Option sets an option of an IncidentService.
type Option func(*IncidentService)
