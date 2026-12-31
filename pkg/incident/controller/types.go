package controller

import (
	"time"
)

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "IncidentReconcileFailed"

// escalationManager is the field manager of the copies of the controller.
const escalationManager = "escalation"

// labelNode is the label of the node of an Incident.
const labelNode = "node"

// action is the one write of a reconcile on an Incident.
type action int

// The actions of a reconcile, in their order: plan gives the first that applies.
const (
	// actionNone writes nothing, and requeues at the wait of the TTL rule.
	actionNone action = iota
	// actionReap deletes the Incident: empty at one minute, resolved and unquarantined, or inactive for the TTL.
	actionReap
	// actionResolve marks resolved each unresolved impact with validation tests after Remediated is Succeeded.
	actionResolve
	// actionEscalate applies the copies of the escalation requests, and keeps them in sync with their sources.
	actionEscalate
)

// maxRequeueInterval is the longest wait before the next reconcile of an Incident that no TTL rule deletes.
// NVSentinel: janitor/pkg/ttl/ttl.go: maxRequeueInterval
const maxRequeueInterval = time.Hour

// emptyIncidentAge is the age at the delete of an Incident with no impact: its call writes an impact well before.
const emptyIncidentAge = time.Minute
