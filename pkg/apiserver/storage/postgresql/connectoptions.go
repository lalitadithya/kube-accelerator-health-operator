package postgresql

import (
	"fmt"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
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

// validate checks the TLS options, the timeouts, the pool and the statements.
func (o ConnectOptions) validate() error {
	certificateWithNoKey := (o.CertFile == "") != (o.KeyFile == "")
	unusedTLSFiles := o.SSLMode == sharedtypes.PostgreSQLSSLModeDisable &&
		(o.CAFile != "" || o.CertFile != "" || o.KeyFile != "")

	switch {
	case !slices.Contains(SSLModes, o.SSLMode):
		return fmt.Errorf("the sslmode %q is not one of %s", o.SSLMode, strings.Join(SSLModes, ", "))
	case certificateWithNoKey:
		return fmt.Errorf("a client certificate and its key file need each other: %w", sharederrors.ErrInvalid)
	case unusedTLSFiles:
		return fmt.Errorf("the sslmode disable uses no TLS file: %w", sharederrors.ErrInvalid)
	case o.Statements == nil:
		return fmt.Errorf("the client needs the statements of a file: %w", sharederrors.ErrInvalid)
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
		return fmt.Errorf(
			"the timeout and the connect timeout must be positive, and the start timeout not negative: %w",
			sharederrors.ErrInvalid,
		)
	case poolNotValid:
		return fmt.Errorf(
			"the pool needs a positive size and lifetime, and no negative number of idle connections: %w",
			sharederrors.ErrInvalid,
		)
	case o.MaxIdleConnections > o.MaxOpenConnections:
		return fmt.Errorf("the pool cannot keep more idle connections than it opens: %w", sharederrors.ErrInvalid)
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
