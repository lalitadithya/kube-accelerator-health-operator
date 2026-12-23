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
)

// appName is the name of the client in the logs and the metrics of MongoDB.
const appName = "kube-accelerator-health-apiserver"

// ConnectOption sets an option of Connect.
type ConnectOption func(*connectOptions)

// connectOptions are the options of Connect.
type connectOptions struct {
	// tracerProvider gives each command a span, or nil for no spans.
	tracerProvider trace.TracerProvider
	// tls is the TLS of the connections, or nil for the TLS of the connection string.
	tls *tls.Config
}

// WithTracerProvider gives each command a span of the provider, as a child of the span of its context.
func WithTracerProvider(provider trace.TracerProvider) ConnectOption {
	return func(o *connectOptions) {
		o.tracerProvider = provider
	}
}

// WithTLS sets the TLS of the connections, and the X.509 authentication of its client certificate when it has one.
func WithTLS(config *tls.Config) ConnectOption {
	return func(o *connectOptions) {
		o.tls = config
	}
}

// Connect returns a client of uri, which sets the hosts, the credentials and TLS, after a ping of the primary.
// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: constructMongoClientOptions
func Connect(ctx context.Context, uri string, timeout time.Duration, opts ...ConnectOption) (*mongo.Client, error) {
	o := &connectOptions{}
	for _, opt := range opts {
		opt(o)
	}

	var tracing *event.CommandMonitor
	if o.tracerProvider != nil {
		tracing = otelmongo.NewMonitor(otelmongo.WithTracerProvider(o.tracerProvider),
			otelmongo.WithMeterProvider(metricnoop.NewMeterProvider()))
	}

	clientOptions := options.Client().ApplyURI(uri).SetAppName(appName).SetTimeout(timeout).
		SetReadPreference(readpref.Primary()).SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).SetMonitor(commitMonitor(metricsMonitor(tracing))).
		SetPoolMonitor(poolMonitor())

	if err := setTLS(clientOptions, o.tls); err != nil {
		return nil, err
	}

	client, err := mongo.Connect(clientOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client: %w", err)
	}

	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to ping the primary: %w", err), Disconnect(client))
	}

	return client, nil
}

// setTLS sets config as the TLS of clientOptions, and with a client certificate the X.509 authentication in $external.
func setTLS(clientOptions *options.ClientOptions, config *tls.Config) error {
	if config == nil {
		return nil
	}

	clientOptions.SetTLSConfig(config)

	if config.GetClientCertificate == nil {
		return nil
	}

	if clientOptions.Auth != nil && clientOptions.Auth.Username != "" {
		return errors.New("the connection string has a user, and the client certificate sets the X.509 " +
			"authentication: remove the user from the connection string")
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

// take returns the number of the commits of the session of lsid, or 0 with no commitMonitor, and forgets the session.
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

	if err := client.Disconnect(ctx); err != nil {
		return fmt.Errorf("failed to disconnect the client: %w", err)
	}

	return nil
}
