package mongodb

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// appName is the name of the client in the logs and the metrics of MongoDB.
const appName = "kube-accelerator-health-apiserver"

// Connect returns a client of the MongoDB of uri for the drivers of this package, after a ping of the primary. A
// process has one client, which all its drivers share. The URI sets the hosts, the replica set, the credentials, TLS
// and X.509. Connect sets the read and write concerns that the drivers need: majority reads and majority writes, on
// the primary. The timeout is the longest time of one operation, and of a transaction with its retries. The command
// monitor of the client counts the commits of each transaction: see commitMonitor.
func Connect(ctx context.Context, uri string, timeout time.Duration) (*mongo.Client, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetAppName(appName).SetTimeout(timeout).
		SetReadPreference(readpref.Primary()).SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).SetMonitor(commitMonitor(nil)))
	if err != nil {
		return nil, err
	}

	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		return nil, errors.Join(err, Disconnect(client))
	}

	return client, nil
}

// commits counts the commitTransaction commands of each session of the clients with commitMonitor.
var commits = &commitCounter{counts: map[string]int{}}

// commitCounter counts the commitTransaction commands of each session, by the ID of the session.
type commitCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

// commitMonitor returns a command monitor that counts the commitTransaction commands of each session, and then calls
// next, when it is not nil. The client of MongoDB sends a commit again after a network error, or after an error with
// the label UnknownTransactionCommitResult. Then the reply of the commit can have a time after a later commit: see
// sharedTimes. A driver on a client with no such monitor keeps no pair from the reply of a commit.
func commitMonitor(next *event.CommandMonitor) *event.CommandMonitor {
	monitor := &event.CommandMonitor{}
	if next != nil {
		*monitor = *next
	}

	monitor.Started = func(ctx context.Context, e *event.CommandStartedEvent) {
		if e.CommandName == "commitTransaction" {
			commits.add(e.Command.Lookup("lsid"))
		}

		if next != nil && next.Started != nil {
			next.Started(ctx, e)
		}
	}

	return monitor
}

// add counts a commit of the session of lsid.
func (c *commitCounter) add(lsid bson.RawValue) {
	key, ok := sessionKey(lsid)
	if !ok {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.counts[key]++
}

// take returns the number of the commits of the session of lsid, and forgets the session. It returns 0 for a session
// of a client with no commitMonitor.
func (c *commitCounter) take(lsid bson.Raw) int {
	key, ok := sessionKey(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: lsid})
	if !ok {
		return 0
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	n := c.counts[key]
	delete(c.counts, key)

	return n
}

// sessionKey returns the key of the session of lsid: the bytes of its ID.
func sessionKey(lsid bson.RawValue) (string, bool) {
	document, ok := lsid.DocumentOK()
	if !ok {
		return "", false
	}

	id, err := document.LookupErr("id")
	if err != nil {
		return "", false
	}

	_, data, ok := id.BinaryOK()

	return string(data), ok
}

// disconnectTimeout is the longest time of a disconnect.
const disconnectTimeout = 10 * time.Second

// Disconnect closes the connections of a client of Connect.
func Disconnect(client *mongo.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), disconnectTimeout)
	defer cancel()

	return client.Disconnect(ctx)
}
