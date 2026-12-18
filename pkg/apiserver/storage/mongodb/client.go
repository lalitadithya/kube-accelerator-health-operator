package mongodb

import (
	"context"
	"errors"
	"time"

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
// the primary. The timeout is the longest time of one operation. It also limits a transaction with its retries,
// because the commit of a transaction does not stop when its context ends.
func Connect(ctx context.Context, uri string, timeout time.Duration) (*mongo.Client, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetAppName(appName).SetTimeout(timeout).
		SetReadPreference(readpref.Primary()).SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()))
	if err != nil {
		return nil, err
	}

	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		return nil, errors.Join(err, Disconnect(client))
	}

	return client, nil
}

// disconnectTimeout is the longest time of a disconnect.
const disconnectTimeout = 10 * time.Second

// Disconnect closes the connections of a client of Connect.
func Disconnect(client *mongo.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), disconnectTimeout)
	defer cancel()

	return client.Disconnect(ctx)
}
