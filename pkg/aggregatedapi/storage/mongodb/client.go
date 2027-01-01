package mongodb

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.opentelemetry.io/contrib/instrumentation/go.mongodb.org/mongo-driver/v2/mongo/otelmongo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// WithStartTimeout pings the primary again each second until it answers, for at most startTimeout.
func WithStartTimeout(startTimeout time.Duration) ConnectOption {
	return func(connectOpts *connectOptions) {
		connectOpts.startTimeout = startTimeout
	}
}

// WithTracerProvider gives each command a span of the provider, as a child of the span of its context.
func WithTracerProvider(provider trace.TracerProvider) ConnectOption {
	return func(connectOpts *connectOptions) {
		connectOpts.tracerProvider = provider
	}
}

// WithTLS sets the TLS of the connections, and the X.509 authentication of its client certificate when it has one.
func WithTLS(config *tls.Config) ConnectOption {
	return func(connectOpts *connectOptions) {
		connectOpts.tls = config
	}
}

// Connect returns a client of uri, which sets the hosts, the credentials and TLS, after a ping of the primary.
// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: constructMongoClientOptions
func Connect(ctx context.Context, uri string, timeout time.Duration, opts ...ConnectOption) (*mongo.Client, error) {
	connectOpts := &connectOptions{}
	for _, opt := range opts {
		opt(connectOpts)
	}

	var tracingMonitor *event.CommandMonitor
	if connectOpts.tracerProvider != nil {
		tracingMonitor = otelmongo.NewMonitor(
			otelmongo.WithTracerProvider(connectOpts.tracerProvider),
			otelmongo.WithMeterProvider(metricnoop.NewMeterProvider()),
		)
	}

	clientOptions := options.Client().
		ApplyURI(uri).
		SetAppName(sharedtypes.DatabaseClientName).
		SetTimeout(timeout).
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).
		SetMonitor(commitMonitor(metricsMonitor(tracingMonitor))).
		SetPoolMonitor(poolMonitor())

	if err := setTLS(clientOptions, connectOpts.tls); err != nil {
		return nil, fmt.Errorf("failed to set the TLS of the client: %w", err)
	}

	client, err := mongo.Connect(clientOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client: %w", err)
	}

	if err := pingPrimary(ctx, client, connectOpts.startTimeout); err != nil {
		return nil, errors.Join(err, Disconnect(client))
	}

	if err := checkTopology(ctx, client); err != nil {
		return nil, errors.Join(err, Disconnect(client))
	}

	return client, nil
}

// checkTopology fails for a standalone server: the groups need the transactions of a replica set or a mongos.
func checkTopology(ctx context.Context, client *mongo.Client) error {
	var hello struct {
		SetName string `bson:"setName"`
		Msg     string `bson:"msg"`
	}

	if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return fmt.Errorf("failed to read the topology of MongoDB: %w", err)
	}

	if hello.SetName == "" && hello.Msg != routerHelloMsg {
		return fmt.Errorf(
			"MongoDB is a standalone server, and the groups need the transactions of a replica set or a mongos: %w",
			sharederrors.ErrUnsupported,
		)
	}

	return nil
}

// pingPrimary pings the primary until it answers, for at most startTimeout, and logs each failed ping but the last one.
func pingPrimary(ctx context.Context, client *mongo.Client, startTimeout time.Duration) error {
	deadline := time.Now().Add(startTimeout)

	for {
		err := client.Ping(ctx, readpref.Primary())
		if err == nil {
			return nil
		}

		lastTry := time.Now().Add(pingRetryInterval).After(deadline)
		if lastTry {
			return fmt.Errorf("failed to ping the primary: %w", err)
		}

		klog.ErrorS(err, "Failed to reach the primary of MongoDB at the start: the apiserver tries again after one second")

		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to ping the primary: %w", errors.Join(err, ctx.Err()))
		case <-time.After(pingRetryInterval):
		}
	}
}

// setTLS sets config as the TLS of clientOptions, and the X.509 authentication in $external for a client certificate.
func setTLS(clientOptions *options.ClientOptions, config *tls.Config) error {
	if config == nil {
		return nil
	}

	clientOptions.SetTLSConfig(config)

	if config.GetClientCertificate == nil {
		return nil
	}

	if clientOptions.Auth != nil && clientOptions.Auth.Username != "" {
		return fmt.Errorf(
			"the connection string has a user, and the client certificate sets the X.509 authentication: %w",
			sharederrors.ErrInvalid,
		)
	}

	clientOptions.SetAuth(options.Credential{AuthMechanism: authMechanismX509, AuthSource: authSourceX509})

	return nil
}

// commits counts the commitTransaction commands of each session of the clients with commitMonitor.
var commits = &commitCounter{counts: map[string]int{}}

// commitCounter counts the commitTransaction commands of each session, by the ID of the session.
type commitCounter struct {
	// mu guards counts.
	mu sync.Mutex

	// counts holds the number of the commits of each session, by the bytes of its ID.
	counts map[string]int
}

// commitMonitor returns a command monitor that counts the commits of each session, then calls next when it is not nil.
func commitMonitor(next *event.CommandMonitor) *event.CommandMonitor {
	monitor := &event.CommandMonitor{}
	if next != nil {
		*monitor = *next
	}

	monitor.Started = func(ctx context.Context, startedEvent *event.CommandStartedEvent) {
		if startedEvent.CommandName == "commitTransaction" {
			commits.add(startedEvent.Command.Lookup("lsid"))
		}

		if next != nil && next.Started != nil {
			next.Started(ctx, startedEvent)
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

// take returns the number of the commits of the session of lsid, or 0 with no commitMonitor, and forgets the session.
func (c *commitCounter) take(lsid bson.Raw) int {
	key, ok := sessionKey(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: lsid})
	if !ok {
		return 0
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	commitCount := c.counts[key]
	delete(c.counts, key)

	return commitCount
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

// Disconnect closes the connections of a client of Connect.
func Disconnect(client *mongo.Client) error {
	ctx, cancel := context.WithTimeout(context.Background(), disconnectTimeout)
	defer cancel()

	if err := client.Disconnect(ctx); err != nil {
		return fmt.Errorf("failed to disconnect the client: %w", err)
	}

	return nil
}
