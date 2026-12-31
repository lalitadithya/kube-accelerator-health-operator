package postgresql

import (
	"math"
	"net/url"
	"strconv"
	"time"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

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

// parameters returns the parameters that Connect adds: the TLS, the timeouts, the target and the application name.
func (o ConnectOptions) parameters() url.Values {
	parameters := url.Values{
		"sslmode":                   {o.SSLMode},
		"connect_timeout":           {strconv.Itoa(max(1, int(math.Ceil(o.ConnectTimeout.Seconds()))))},
		idleTransactionTimeout:      {strconv.FormatInt(max(1, o.Timeout.Milliseconds()), 10)},
		targetSessionAttrs:          {"read-write"},
		"fallback_application_name": {sharedtypes.DatabaseClientName},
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
