package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/lib/pq"
)

// appName is the name of the client in the activity of PostgreSQL, unless the connection string sets another one.
const appName = "kube-accelerator-health-apiserver"

// idleTransactionTimeout ends the transaction of a frozen process, so that its row lock of the counter holds no write.
const idleTransactionTimeout = "idle_in_transaction_session_timeout"

// The pool of the connections of a Client.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: ConfigureConnectionPool
const (
	// maxOpenConnections is the most connections of the pool.
	maxOpenConnections = 25

	// maxIdleConnections is the most idle connections that the pool keeps.
	maxIdleConnections = 10

	// connectionLifetime is the longest life of a connection of the pool.
	connectionLifetime = time.Hour
)

// SSLModeDisable is the sslmode with no TLS, which uses no TLS file.
const SSLModeDisable = "disable"

// SSLModes are the values of ConnectOptions.SSLMode.
var SSLModes = []string{SSLModeDisable, "allow", "prefer", "require", "verify-ca", "verify-full"}

// errInvalidConnectionString is the error of a connection string that does not parse. It shows no part of the string.
var errInvalidConnectionString = errors.New("the connection string is not valid")

// ConnectOptions are the TLS parameters of the connections of Connect. The connection string must not set them.
type ConnectOptions struct {
	// SSLMode is the sslmode of the connections: disable, allow, prefer, require, verify-ca or verify-full.
	SSLMode string

	// CAFile is the file of the CA certificates that check the certificate of the server, or empty.
	CAFile string

	// CertFile is the file of the client certificate for the certificate authentication, or empty.
	CertFile string

	// KeyFile is the file of the key of the client certificate, or empty.
	KeyFile string
}

// Client is the pool of the connections of a process to PostgreSQL, which the drivers of the process share.
type Client struct {
	// db is the pool of the connections of the reads and the writes.
	db *sql.DB

	// dataSource is the connection string with the parameters of Connect. It can hold a password: never log it.
	dataSource string

	// timeout is the longest time of one operation, such as a read or the transaction of a write.
	timeout time.Duration
}

// Connect returns a client of the server and the user of connectionString, with the TLS of the options, after a ping.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: newPostgreSQLStore
func Connect(
	ctx context.Context,
	connectionString string,
	timeout time.Duration,
	options ConnectOptions,
) (*Client, error) {
	if err := options.validate(); err != nil {
		return nil, fmt.Errorf("failed to check the options of the connections: %w", err)
	}

	if err := checkUnset(connectionString); err != nil {
		return nil, fmt.Errorf("failed to check the connection string: %w", err)
	}

	dataSource, err := withParameters(connectionString, options.parameters(timeout))
	if err != nil {
		return nil, fmt.Errorf("failed to add the options to the connection string: %w", err)
	}

	connector, err := pq.NewConnector(dataSource)
	if err != nil {
		return nil, errInvalidConnectionString
	}

	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(maxOpenConnections)
	db.SetMaxIdleConns(maxIdleConnections)
	db.SetConnMaxLifetime(connectionLifetime)

	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if err := db.PingContext(pingCtx); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to ping PostgreSQL: %w", err), db.Close())
	}

	client := &Client{
		db:         db,
		dataSource: dataSource,
		timeout:    timeout,
	}

	return client, nil
}

// Close closes the connections of the pool. The LISTEN connections end with their watches.
func (c *Client) Close() error {
	if err := c.db.Close(); err != nil {
		return fmt.Errorf("failed to close the pool of the connections: %w", err)
	}

	return nil
}

// validate checks the sslmode, that a client certificate has its key, and that the sslmode disable has no TLS file.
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
	default:
		return nil
	}
}

// parameters returns the parameters that Connect adds: the TLS, the timeouts and fallback_application_name.
func (o ConnectOptions) parameters(timeout time.Duration) url.Values {
	parameters := url.Values{
		"sslmode":                   {o.SSLMode},
		"connect_timeout":           {strconv.Itoa(max(1, int(math.Ceil(timeout.Seconds()))))},
		idleTransactionTimeout:      {strconv.FormatInt(max(1, timeout.Milliseconds()), 10)},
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

	switch {
	case given.SSLMode != unset.SSLMode:
		return errors.New("the connection string sets sslmode")
	case given.SSLRootCert != unset.SSLRootCert:
		return errors.New("the connection string sets sslrootcert")
	case given.SSLCert != unset.SSLCert:
		return errors.New("the connection string sets sslcert")
	case given.SSLKey != unset.SSLKey:
		return errors.New("the connection string sets sslkey")
	case given.ConnectTimeout != unset.ConnectTimeout:
		return errors.New("the connection string sets connect_timeout")
	case given.Runtime[idleTransactionTimeout] != "":
		return errors.New("the connection string sets " + idleTransactionTimeout)
	default:
		return nil
	}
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
