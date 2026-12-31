package postgresql

import (
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/utils/clock"
)

// idleTransactionTimeout ends the transaction of a frozen process, so that its row lock of the counter holds no write.
const idleTransactionTimeout = "idle_in_transaction_session_timeout"

// targetSessionAttrs makes a new connection refuse a server that is a standby or read-only, such as an old primary.
const targetSessionAttrs = "target_session_attrs"

// binaryParameters makes lib/pq send each statement with its parameters in one round trip, and bytes as binary data.
const binaryParameters = "binary_parameters"

// connectRetryInterval is the wait between two tries of the first connection of Connect.
const connectRetryInterval = time.Second

// The defaults of the pool of the connections of a Client, which the flags of the apiserver use.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: ConfigureConnectionPool
const (
	// DefaultMaxOpenConnections is the default of ConnectOptions.MaxOpenConnections.
	DefaultMaxOpenConnections = 25

	// DefaultMaxIdleConnections is the default of ConnectOptions.MaxIdleConnections.
	DefaultMaxIdleConnections = 10

	// DefaultConnectionLifetime is the default of ConnectOptions.ConnectionLifetime.
	DefaultConnectionLifetime = time.Hour
)

// storageName names PostgreSQL in the list metrics of the stores.
const storageName = "postgresql"

// The attributes of the spans of the driver.
const (
	// resourceAttribute is the resource of a call of the driver.
	resourceAttribute = attribute.Key("storage.resource")

	// keyAttribute is the key of a get or a write.
	keyAttribute = attribute.Key("storage.key")

	// revisionAttribute is the revision of a read, or the revision after which a watch reads the events.
	revisionAttribute = attribute.Key("storage.revision")
)

// maxNameLength is the longest name of a schema, a table, an index or a channel of PostgreSQL, in bytes.
const maxNameLength = 63

// setupLock is the key of the advisory lock that makes the setups of the tables run one at a time in a database.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: setupLockKey
const setupLock int64 = 2026122401

// The retention of the events.
const (
	// eventRetention is the age after which the driver deletes an event: a read or a watch before it is too old.
	eventRetention = 5 * time.Minute

	// retentionPeriod is the time between two runs of the retention: the events, the partitions and the table sizes.
	retentionPeriod = time.Minute

	// retentionBatch is the most events of one delete of the retention, which commits on its own.
	retentionBatch = 1000

	// retentionLock is the first key of the advisory lock of the retention. The second key is the table of the events.
	retentionLock int32 = 2026122402
)

// The suffixes of the names of the tables of a resource.
const (
	// eventsSuffix ends the name of the table of the events.
	eventsSuffix = "_events"

	// eventsKeySuffix ends the name of the index of the events by key.
	eventsKeySuffix = "_events_key"
)

// The reasons of the end of a watch, in the metric of the watch ends of mvcc.
const (
	// endConnectionLost is a watch that did not listen and read again within eventRetention after a failure.
	endConnectionLost = "connection_lost"
)

// The tables of a resource, in the metric of the table sizes.
const (
	// tableObjects is the table of the current entries.
	tableObjects = "objects"

	// tableEvents is the table of the events.
	tableEvents = "events"
)

// The weekly partitions of the history.
const (
	// partitionsAhead is the time after now that the partitions cover, also for the clock skew of the replicas.
	partitionsAhead = 14 * 24 * time.Hour

	// daysOfWeek is the length of the week of a partition, in days.
	daysOfWeek = 7

	// partitionDateLayout is the format of the first day of the week of a partition, at the end of its name.
	partitionDateLayout = "20060102"

	// partitionLockTimeout is the longest wait of a create or a drop of a partition for the lock of the table.
	partitionLockTimeout = 2 * time.Second
)

// History is the retention and the clock of the history, whose entries stay in a range partition for each UTC week.
type History struct {
	// Retention is the age after which the partition of a week goes: the age of its newest entry.
	Retention time.Duration

	// Clock gives the weeks of the partitions.
	Clock clock.PassiveClock
}

// keyRange is the range of the keys of a partition.
type keyRange struct {
	// start is the first key of the partition.
	start string

	// end is the first key after the partition.
	end string
}

// statementField is one statement of a PostgreSQLStatementsSpec: its name in the file, and its SQL in the spec.
type statementField struct {
	// name is the name of the statement in the file.
	name string

	// sql points to the SQL of the statement in its spec.
	sql *string

	// ddl tells that the statement changes the schema: PostgreSQL cannot PREPARE it.
	ddl bool
}

// The limits of a watch.
const (
	// eventPage is the most events of one read of a watch.
	eventPage = 100

	// notificationBuffer is the capacity of the channel of the notifications of a LISTEN connection.
	notificationBuffer = 32

	// keepaliveInterval is the time with no notification after which a watch pings its LISTEN connection.
	keepaliveInterval = 30 * time.Second
)

// The waits of a watch that listens again after a failure of its connection or of a read.
const (
	// firstRetryWait is the wait before the first try to listen again.
	firstRetryWait = 100 * time.Millisecond

	// maxRetryWait is the longest wait between two tries to listen again.
	maxRetryWait = 5 * time.Second
)
