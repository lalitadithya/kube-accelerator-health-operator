package postgresql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/lib/pq"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// binaryParametersPair finds the parameter binaryParameters in a connection string of key=value pairs.
var binaryParametersPair = regexp.MustCompile(`(^|\s)` + binaryParameters + `\s*=`)

// SSLModes are the values of ConnectOptions.SSLMode.
var SSLModes = []string{sharedtypes.PostgreSQLSSLModeDisable, "allow", "prefer", "require", "verify-ca", "verify-full"}

// errInvalidConnectionString is the error of a connection string that does not parse. It shows no part of the string.
var errInvalidConnectionString = fmt.Errorf("the connection string is not valid: %w", sharederrors.ErrInvalid)

// Client is the pool of the connections of a process to PostgreSQL, which the drivers of the process share.
type Client struct {
	// db is the pool of the connections of the reads and the writes.
	db *sql.DB

	// dataSource is the connection string with the parameters of Connect. It can hold a password: never log it.
	dataSource string

	// timeout is the longest time of one operation, such as a read or the transaction of a write.
	timeout time.Duration

	// maxIdleConnections is the most idle connections that the pool keeps.
	maxIdleConnections int

	// statements are the SQL of the drivers, with the names of the resources in braces.
	statements *incidentv1alpha1.PostgreSQLStatementsSpec

	// closingIdle tells that a goroutine closes the idle connections of the pool.
	closingIdle atomic.Bool
}

// Connect returns a client of the server and the user of connectionString after a ping, which it tries again.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: newPostgreSQLStore
func Connect(ctx context.Context, connectionString string, options ConnectOptions) (*Client, error) {
	RegisterMetrics()

	if err := options.validate(); err != nil {
		return nil, fmt.Errorf("failed to check the options of the connections: %w", err)
	}

	if err := checkUnset(connectionString); err != nil {
		return nil, fmt.Errorf("failed to check the connection string: %w", err)
	}

	parameters := options.parameters()
	if !setsBinaryParameters(connectionString) {
		parameters.Set(binaryParameters, "yes")
	}

	dataSource, err := withParameters(connectionString, parameters)
	if err != nil {
		return nil, fmt.Errorf("failed to add the options to the connection string: %w", err)
	}

	connector, err := pq.NewConnector(dataSource)
	if err != nil {
		return nil, errInvalidConnectionString
	}

	client := &Client{
		dataSource:         dataSource,
		timeout:            options.Timeout,
		maxIdleConnections: options.MaxIdleConnections,
		statements:         options.Statements,
	}

	connector.Dialer(timeoutDialer{
		timeout: options.Timeout,
		client:  client,
	})

	client.db = sql.OpenDB(connector)
	client.db.SetMaxOpenConns(options.MaxOpenConnections)
	client.db.SetMaxIdleConns(options.MaxIdleConnections)
	client.db.SetConnMaxLifetime(options.ConnectionLifetime)

	if err := client.ping(ctx, options.StartTimeout); err != nil {
		return nil, errors.Join(err, client.db.Close())
	}

	addClient(client)

	return client, nil
}

// ping pings the server until it answers, for at most startTimeout, and logs each failed try but the last one.
func (c *Client) ping(ctx context.Context, startTimeout time.Duration) error {
	deadline := time.Now().Add(startTimeout)

	for {
		pingCtx, cancel := context.WithTimeout(ctx, c.timeout)
		err := c.db.PingContext(pingCtx)

		cancel()

		if err == nil {
			return nil
		}

		lastTry := time.Now().Add(connectRetryInterval).After(deadline)
		if lastTry {
			return fmt.Errorf("failed to ping PostgreSQL: %w", err)
		}

		klog.ErrorS(err, "Failed to connect to PostgreSQL at the start: the apiserver tries again after one second")

		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to ping PostgreSQL: %w", errors.Join(err, ctx.Err()))
		case <-time.After(connectRetryInterval):
		}
	}
}

// Close closes the connections of the pool. The LISTEN connections end with their watches.
func (c *Client) Close() error {
	removeClient(c)

	if err := c.db.Close(); err != nil {
		return fmt.Errorf("failed to close the pool of the connections: %w", err)
	}

	return nil
}

// begin starts a READ COMMITTED transaction on a connection of the pool: no cancel of ctx ends its commit.
func (c *Client) begin(ctx context.Context) (*sql.Conn, *sql.Tx, error) {
	conn, tx, err := c.tryBegin(ctx)
	if err != nil {
		closedConnection := errors.Is(err, driver.ErrBadConn)
		if closedConnection {
			conn, tx, err = c.tryBegin(ctx)
		}
	}

	return conn, tx, err
}

// tryBegin gets a connection of the pool within ctx, and begins a transaction with no cancel, as begin needs.
func (c *Client) tryBegin(ctx context.Context) (*sql.Conn, *sql.Tx, error) {
	conn, err := c.db.Conn(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get a connection of the pool: %w", err)
	}

	tx, err := conn.BeginTx(context.WithoutCancel(ctx), readCommitted)
	if err != nil {
		release(conn)

		return nil, nil, fmt.Errorf("failed to begin a transaction: %w", err)
	}

	return conn, tx, nil
}

// release gives conn back to the pool, and only logs a failure: the pool closes a lost connection itself.
func release(conn *sql.Conn) {
	if err := conn.Close(); err != nil && !errors.Is(err, sql.ErrConnDone) {
		klog.V(4).InfoS("Failed to give a connection back to the pool", "err", err)
	}
}

// closeIdle closes the idle connections of the pool after a lost connection: they likely lead to the lost server too.
func (c *Client) closeIdle() {
	if !c.closingIdle.CompareAndSwap(false, true) {
		return
	}
	defer c.closingIdle.Store(false)

	c.db.SetMaxIdleConns(0)
	c.db.SetMaxIdleConns(c.maxIdleConnections)
}

// checkUnset returns an error when the connection string sets a parameter that Connect sets.
func checkUnset(connectionString string) error {
	given, err := pq.NewConfig(connectionString)
	if err != nil {
		return errInvalidConnectionString
	}

	unset, err := pq.NewConfig("")
	if err != nil {
		return fmt.Errorf("failed to read the PostgreSQL variables of the environment: %w", err)
	}

	if parameter := setParameter(&given, &unset); parameter != "" {
		return fmt.Errorf("the connection string sets %s: %w", parameter, sharederrors.ErrInvalid)
	}

	return nil
}

// setParameter returns the name of a parameter of Connect that given sets and unset does not, or empty for none.
func setParameter(given, unset *pq.Config) string {
	switch {
	case given.SSLMode != unset.SSLMode:
		return "sslmode"
	case given.SSLRootCert != unset.SSLRootCert:
		return "sslrootcert"
	case given.SSLCert != unset.SSLCert:
		return "sslcert"
	case given.SSLKey != unset.SSLKey:
		return "sslkey"
	case given.ConnectTimeout != unset.ConnectTimeout:
		return "connect_timeout"
	case given.Runtime[idleTransactionTimeout] != "":
		return idleTransactionTimeout
	case given.TargetSessionAttrs != unset.TargetSessionAttrs:
		return targetSessionAttrs
	default:
		return ""
	}
}

// setsBinaryParameters reports whether the connection string sets binaryParameters, in its URL or as a key=value pair.
func setsBinaryParameters(connectionString string) bool {
	isURL := strings.HasPrefix(connectionString, "postgres://") || strings.HasPrefix(connectionString, "postgresql://")
	if !isURL {
		return binaryParametersPair.MatchString(connectionString)
	}

	uri, err := url.Parse(connectionString)

	return err == nil && uri.Query().Has(binaryParameters)
}

// withParameters adds the parameters to the query of a URL, or as key=value pairs at the end of another string.
func withParameters(connectionString string, parameters url.Values) (string, error) {
	isURL := strings.HasPrefix(connectionString, "postgres://") || strings.HasPrefix(connectionString, "postgresql://")

	if !isURL {
		var dataSource strings.Builder

		dataSource.WriteString(connectionString)

		for _, key := range slices.Sorted(maps.Keys(parameters)) {
			dataSource.WriteString(" " + key + "=" + quoteValue(parameters.Get(key)))
		}

		return dataSource.String(), nil
	}

	uri, err := url.Parse(connectionString)
	if err != nil {
		return "", errInvalidConnectionString
	}

	query := uri.Query()
	maps.Copy(query, parameters)
	uri.RawQuery = query.Encode()

	return uri.String(), nil
}

// quoteValue quotes a value of a key=value connection string that has a space, a backslash or a quote.
// NVSentinel: store-client/pkg/utils/pq.go: QuotePQValue
func quoteValue(value string) string {
	needsQuote := strings.ContainsAny(value, `\'`) || strings.ContainsFunc(value, unicode.IsSpace)
	if !needsQuote {
		return value
	}

	replacer := strings.NewReplacer(`\`, `\\`, `'`, `\'`)

	return "'" + replacer.Replace(value) + "'"
}
