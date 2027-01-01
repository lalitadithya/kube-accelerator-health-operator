package mongodb

import (
	"crypto/tls"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/utils/clock"
)

// pingRetryInterval is the wait between two pings of the primary at the start of Connect.
const pingRetryInterval = time.Second

// routerHelloMsg is the msg of the hello reply of a mongos, which routes to the replica sets of a sharded cluster.
const routerHelloMsg = "isdbgrid"

// ConnectOption sets an option of Connect.
type ConnectOption func(*connectOptions)

// connectOptions are the options of Connect.
type connectOptions struct {
	// tracerProvider gives each command a span, or nil for no spans.
	tracerProvider trace.TracerProvider
	// tls is the TLS of the connections, or nil for the TLS of the connection string.
	tls *tls.Config

	// startTimeout is the longest time of the pings of the primary at the start, or 0 for one ping.
	startTimeout time.Duration
}

// disconnectTimeout is the longest time of a disconnect.
const disconnectTimeout = 10 * time.Second

// storageName names MongoDB in the list metrics of the stores.
const storageName = "mongodb"

// revisionID is the ID of the document of the counter in <resource>_meta.
const revisionID = "revision"

// slotsID is the ID of the document of the slots in <resource>_meta, which no transaction writes.
const slotsID = "slots"

// sharedTimes is the number of the slots of cluster times in the document of the slots.
const sharedTimes = 1024

// slotRetryDelay is the wait of the recorder before it records the pending slots again, after a failed record.
const slotRetryDelay = time.Second

// The fields of the documents.
const (
	// fieldValue is the value of an entry, or of the counter.
	fieldValue = "value"

	// fieldRev is the mod revision of an entry, or the revision of a slot.
	fieldRev = "rev"

	// fieldDeleted marks a tombstone.
	fieldDeleted = "deleted"

	// fieldTimes holds the slots of the cluster times in the document of the slots.
	fieldTimes = "times"

	// fieldAt is the cluster time of a slot.
	fieldAt = "at"

	// fieldCreatedAt is the time of the insert of an entry of the history: a BSON date that the TTL index reads.
	fieldCreatedAt = "createdAt"
)

// matchStage is the stage of a pipeline of MongoDB that selects documents.
const matchStage = "$match"

// The codes of the errors of MongoDB that the driver reads.
const (
	// codeNamespaceExists tells that a collection exists.
	codeNamespaceExists = 48

	// codeSnapshotTooOld tells that a read at a cluster time is older than the snapshot window of MongoDB.
	codeSnapshotTooOld = 239
)

// slotTime is a revision and the cluster time of the state of exactly that revision.
type slotTime struct {
	// revision is the revision of the slot.
	revision int64

	// at is the cluster time of the state of exactly revision.
	at bson.Timestamp
}

// counterDocument is the document of the counter in <resource>_meta.
type counterDocument struct {
	// Value is the value of the counter: the current revision.
	Value int64 `bson:"value"`
}

// timesDocument is the document of the slots in <resource>_meta, with the slots that a read asks for.
type timesDocument struct {
	// Times holds the slots, by their number in decimal.
	Times map[string]sharedTime `bson:"times"`
}

// sharedTime is a slot of the document of the slots: the cluster time of the state of exactly a revision.
type sharedTime struct {
	// Rev is the revision of the slot.
	Rev int64 `bson:"rev"`

	// At is the cluster time of the state of exactly Rev.
	At bson.Timestamp `bson:"at"`
}

// counterAndEntry is the result of the read of a Get: the value of the counter, and the document of the key or none.
type counterAndEntry struct {
	// Value is the value of the counter: the current revision.
	Value int64 `bson:"value"`

	// Entries holds the document of the key, or nothing for no entry.
	Entries []object `bson:"entries"`
}

// The error labels of MongoDB that the transaction of a group reads.
const (
	// labelTransientTransaction tells that the transaction aborted, and that it can run again.
	labelTransientTransaction = "TransientTransactionError"

	// labelUnknownCommitResult tells that a commit can have run, and that it can run again.
	labelUnknownCommitResult = "UnknownTransactionCommitResult"
)

// The waits before a run of the transaction of a group after a transient error: a random part of the wait.
const (
	// firstRetryWait is the wait before the second run.
	firstRetryWait = 5 * time.Millisecond

	// maxRetryWait is the longest wait before a run.
	maxRetryWait = 500 * time.Millisecond
)

// written is the result of the transaction of a group: the revisions of the writes that passed, and the time before.
type written struct {
	// first is the revision of the first write that passed.
	first int64

	// count is the number of the writes that passed. Their revisions start at first.
	count int64

	// from is the operation time of the increment: the state of exactly first-1.
	from bson.Timestamp
}

// The TTL index of the history.
const (
	// ttlIndex is the name of the TTL index of the history on fieldCreatedAt.
	ttlIndex = "createdAt_ttl"

	// agePeriod is the time between two reads of the age of the oldest entry of the history.
	agePeriod = time.Minute

	// codeIndexOptionsConflict tells that an index of the same name has other options, such as another TTL.
	codeIndexOptionsConflict = 85
)

// History is the retention and the clock of the history, whose entries a TTL index of MongoDB deletes.
type History struct {
	// Retention is the age after which MongoDB deletes an entry of the history, from the time of its insert.
	Retention time.Duration

	// Clock gives the time of the insert of each entry of the history.
	Clock clock.PassiveClock
}

// insertTime is the projection of the time of the insert of an entry of the history.
type insertTime struct {
	// CreatedAt is the time of the insert.
	CreatedAt time.Time `bson:"createdAt"`
}

// subsystemMongoDB is the subsystem of the metrics of MongoDB only.
const subsystemMongoDB = "mongodb"

// The reasons of a 410 answer, in the metric tooOld.
const (
	// tooOldNoSlot is an older revision with no recorded time and no slot.
	tooOldNoSlot = "no_slot"

	// tooOldSnapshotWindow is a recorded time before the snapshot window of MongoDB.
	tooOldSnapshotWindow = "snapshot_window"

	// tooOldNoClusterTime is a watch from a revision with no known cluster time.
	tooOldNoClusterTime = "no_cluster_time"

	// tooOldInsideGroup is an exact read at a revision inside a group, which no snapshot holds.
	tooOldInsideGroup = "inside_group"
)

// The reasons of the end of a change stream, in the metric of the watch ends of mvcc.
const (
	// endClosedCursor is a cursor that the server closed.
	endClosedCursor = "closed_cursor"

	// endNewCursor is a change stream that the client started again on a new cursor.
	endNewCursor = "new_cursor"

	// endStreamError is any other error of the change stream.
	endStreamError = "stream_error"
)

// The X.509 authentication of a client certificate: its mechanism, and the database of its users.
const (
	// authMechanismX509 is the mechanism of the X.509 authentication.
	authMechanismX509 = "MONGODB-X509"
	// authSourceX509 is the database of the users of the X.509 authentication.
	authSourceX509 = "$external"
)

// closeTimeout is the longest time of the close of a change stream.
const closeTimeout = 10 * time.Second

// The types of the events of a change stream that the driver writes.
const (
	// operationInsert is the event of a create.
	operationInsert = "insert"

	// operationReplace is the event of an update, or of a tombstone.
	operationReplace = "replace"

	// operationDelete is the event of the delete that follows a tombstone.
	operationDelete = "delete"
)

// change is an event of the change stream of <resource>_objects.
type change struct {
	// OperationType is the type of the event.
	OperationType string `bson:"operationType"`

	// ClusterTime is the cluster time of the write.
	ClusterTime bson.Timestamp `bson:"clusterTime"`

	// DocumentKey holds the ID of the document.
	DocumentKey struct {
		// ID is the ID of the document.
		ID string `bson:"_id"`
	} `bson:"documentKey"`

	// FullDocument is the document after an insert or a replace.
	FullDocument *object `bson:"fullDocument"`
}

// The sources of the cluster times of a driver, in the order in which a later source wins a tie.
const (
	// writeTimes are the operation times of the increments of the groups: before the commits of their revisions.
	writeTimes = iota

	// listTimes are the times of the snapshots of the lists: the states of their revisions.
	listTimes

	// eventTimes are the cluster times of the events: the commits of their groups, at the state of the last revision.
	eventTimes

	// timeSources is the number of the sources.
	timeSources
)

// keptTimes is the number of the cluster times that a driver keeps for each source.
const keptTimes = 64

// revisionTime is a revision and a cluster time of it.
type revisionTime struct {
	// revision is the revision, or 0 for an empty place.
	revision int64

	// time is a cluster time of the revision.
	time bson.Timestamp
}
