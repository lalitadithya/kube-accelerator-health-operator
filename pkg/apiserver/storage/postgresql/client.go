package postgresql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/lib/pq"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// appName is the name of the client in the activity of PostgreSQL, unless the connection string sets another one.
const appName = "kube-accelerator-health-apiserver"

// idleTransactionTimeout ends the transaction of a frozen process, so that its row lock of the counter holds no write.
const idleTransactionTimeout = "idle_in_transaction_session_timeout"

// targetSessionAttrs makes a new connection refuse a server that is a standby or read-only, such as an old primary.
const targetSessionAttrs = "target_session_attrs"

// binaryParameters makes lib/pq send each statement with its parameters in one round trip, and bytes as binary data.
const binaryParameters = "binary_parameters"

// binaryParametersPair finds the parameter binaryParameters in a connection string of key=value pairs.
var binaryParametersPair = regexp.MustCompile(`(^|\s)` + binaryParameters + `\s*=`)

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

// SSLModeDisable is the sslmode with no TLS, which uses no TLS file.
const SSLModeDisable = "disable"

// SSLModes are the values of ConnectOptions.SSLMode.
var SSLModes = []string{SSLModeDisable, "allow", "prefer", "require", "verify-ca", "verify-full"}

// errInvalidConnectionString is the error of a connection string that does not parse. It shows no part of the string.
var errInvalidConnectionString = errors.New("the connection string is not valid")

// ConnectOptions are the parameters of Connect: the TLS, the timeouts and the pool of the connections, and the SQL.
type ConnectOptions struct {
	// SSLMode is the sslmode of the connections: disable, allow, prefer, require, verify-ca or verify-full.
	SSLMode string

	// CAFile is the file of the CA certificates that check the certificate of the server, or empty.
	CAFile string

	// CertFile is the file of the client certificate for the certificate authentication, or empty.
	CertFile string

	// KeyFile is the file of the key of the client certificate, or empty.
	KeyFile string

	// Timeout is the longest time of one operation, such as a read or the transaction of a write.
	Timeout time.Duration

	// ConnectTimeout is the longest time of the start of one connection, in whole seconds: TCP, TLS and the login.
	ConnectTimeout time.Duration

	// StartTimeout is the longest time of the tries of the first connection of Connect, or 0 for one try.
	StartTimeout time.Duration

	// MaxOpenConnections is the most connections of the pool.
	MaxOpenConnections int

	// MaxIdleConnections is the most idle connections that the pool keeps.
	MaxIdleConnections int

	// ConnectionLifetime is the longest life of a connection of the pool.
	ConnectionLifetime time.Duration

	// Statements are the SQL of the drivers of the client, from LoadStatements.
	Statements *incidentv1alpha1.PostgreSQLStatementsSpec
}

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

	closedConnection := errors.Is(err, driver.ErrBadConn)
	if closedConnection {
		conn, tx, err = c.tryBegin(ctx)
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

// validate checks the TLS options, the timeouts, the pool and the statements.
func (o ConnectOptions) validate() error {
	certificateWithNoKey := (o.CertFile == "") != (o.KeyFile == "")
	unusedTLSFiles := o.SSLMode == SSLModeDisable && (o.CAFile != "" || o.CertFile != "" || o.KeyFile != "")

	switch {
	case !slices.Contains(SSLModes, o.SSLMode):
		return fmt.Errorf("the sslmode %q is not one of %s", o.SSLMode, strings.Join(SSLModes, ", "))
	case certificateWithNoKey:
		return errors.New("a client certificate and its key file need each other")
	case unusedTLSFiles:
		return errors.New("the sslmode disable uses no TLS file")
	case o.Statements == nil:
		return errors.New("the client needs the statements of a file")
	default:
		return o.validateLimits()
	}
}

// validateLimits checks the timeouts and the pool.
func (o ConnectOptions) validateLimits() error {
	timeoutsNotPositive := o.Timeout <= 0 || o.ConnectTimeout <= 0 || o.StartTimeout < 0
	poolNotValid := o.MaxOpenConnections <= 0 || o.MaxIdleConnections < 0 || o.ConnectionLifetime <= 0

	switch {
	case timeoutsNotPositive:
		return errors.New("the timeout and the connect timeout must be positive, and the start timeout not negative")
	case poolNotValid:
		return errors.New("the pool needs a positive size and lifetime, and no negative number of idle connections")
	case o.MaxIdleConnections > o.MaxOpenConnections:
		return errors.New("the pool cannot keep more idle connections than it opens")
	default:
		return nil
	}
}

// parameters returns the parameters that Connect adds: the TLS, the timeouts, the target and the application name.
func (o ConnectOptions) parameters() url.Values {
	parameters := url.Values{
		"sslmode":                   {o.SSLMode},
		"connect_timeout":           {strconv.Itoa(max(1, int(math.Ceil(o.ConnectTimeout.Seconds()))))},
		idleTransactionTimeout:      {strconv.FormatInt(max(1, o.Timeout.Milliseconds()), 10)},
		targetSessionAttrs:          {"read-write"},
		"fallback_application_name": {appName},
	}

	if o.CAFile != "" {
		parameters.Set("sslrootcert", o.CAFile)
	}

	if o.CertFile != "" {
		parameters.Set("sslcert", o.CertFile)
		parameters.Set("sslkey", o.KeyFile)
	}

	return parameters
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
		return errors.New("the connection string sets " + parameter)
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

// timeoutDialer opens the connections of the pool of a client: a read or a write that waits longer than timeout fails.
type timeoutDialer struct {
	// timeout is the longest wait of one read or one write: the timeout of the client.
	timeout time.Duration

	// client closes its idle connections after a lost connection.
	client *Client
}

// Dial implements pq.Dialer.
func (d timeoutDialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}

// DialTimeout implements pq.Dialer.
func (d timeoutDialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	return d.DialContext(ctx, network, address)
}

// DialContext implements pq.DialerContext.
func (d timeoutDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}

	timedConn := &timeoutConn{
		Conn:    conn,
		timeout: d.timeout,
		client:  d.client,
	}

	return timedConn, nil
}

// timeoutConn is a connection whose reads and writes fail after its timeout, also when the server does not answer.
type timeoutConn struct {
	net.Conn

	// timeout is the longest wait of one read or one write.
	timeout time.Duration

	// client closes its idle connections when a read or a write of an open connection fails.
	client *Client

	// startDeadline is the deadline of the start of the connection, which lib/pq sets and then clears, or zero.
	startDeadline time.Time

	// open tells that lib/pq cleared the deadline of the start: the connection started, and it serves the pool.
	open bool
}

// SetDeadline implements net.Conn: lib/pq sets the deadline of the start of a connection, then clears it.
func (c *timeoutConn) SetDeadline(deadline time.Time) error {
	c.startDeadline = deadline
	c.open = deadline.IsZero()

	if err := c.Conn.SetDeadline(deadline); err != nil {
		return fmt.Errorf("failed to set the deadline of the connection: %w", err)
	}

	return nil
}

// Read implements net.Conn with a deadline of timeout from the start of the read, or the deadline of the start.
func (c *timeoutConn) Read(b []byte) (int, error) {
	if err := c.SetReadDeadline(c.deadline()); err != nil {
		return 0, fmt.Errorf("failed to set the deadline of a read: %w", err)
	}

	n, err := c.Conn.Read(b)
	c.closeIdleAfter(err)

	return n, err
}

// Write implements net.Conn with a deadline of timeout from the start of the write, or the deadline of the start.
func (c *timeoutConn) Write(b []byte) (int, error) {
	if err := c.SetWriteDeadline(c.deadline()); err != nil {
		return 0, fmt.Errorf("failed to set the deadline of a write: %w", err)
	}

	n, err := c.Conn.Write(b)
	c.closeIdleAfter(err)

	return n, err
}

// deadline returns the deadline of a read or a write that starts now: after timeout, or at the deadline of the start.
func (c *timeoutConn) deadline() time.Time {
	deadline := time.Now().Add(c.timeout)

	startEndsFirst := !c.startDeadline.IsZero() && c.startDeadline.Before(deadline)
	if startEndsFirst {
		return c.startDeadline
	}

	return deadline
}

// closeIdleAfter makes the client close its idle connections after a failed read or write of an open connection.
func (c *timeoutConn) closeIdleAfter(err error) {
	if err != nil && c.open {
		c.client.closeIdle()
	}
}
