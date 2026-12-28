package grouplock

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"
	"k8s.io/klog/v2"
)

// clientName is the name of the connections of the apiserver in Valkey.
const clientName = "kube-accelerator-health-apiserver"

// commandTimeout is the longest wait for the answer to one command, also with a reconnect: two periods of a CPU quota.
const commandTimeout = 200 * time.Millisecond

// skipTime is the time after an error of Valkey in which a client sends no command: its groups commit with no lock.
const skipTime = time.Second

// connectionTimeout is the longest dial of a connection with no command, and the longest wait for an answer on it.
const connectionTimeout = time.Second

// connectionRetries is the most tries again after a network error: after a restart, each old connection fails once.
const connectionRetries = 4

// keyPrefix starts the keys of the locks in Valkey.
const keyPrefix = "kube-accelerator-health/group-lock/"

// Options are the settings of a Client.
type Options struct {
	// Address is the host and the port of Valkey.
	Address string

	// PasswordFile is the file with the password of the default user of Valkey.
	PasswordFile string

	// CAFile is the file of the CA certificates of the certificate of Valkey, for TLS, or empty for no TLS.
	CAFile string

	// TTL is the longest hold of a lock: Valkey then frees it.
	TTL time.Duration
}

// Client takes the locks of the groups in one Valkey, which the apiservers share.
type Client struct {
	// valkey is the client of Valkey.
	valkey valkey.Client

	// ttl is the longest hold of a lock.
	ttl time.Duration

	// skipUntil is the Unix time in nanoseconds before which the client sends no command, after an error of Valkey.
	skipUntil atomic.Int64
}

// NewClient returns a client of the Valkey of options. Valkey can be down: each group then commits with no lock.
func NewClient(options Options) (*Client, error) {
	password, err := os.ReadFile(options.PasswordFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the password of Valkey: %w", err)
	}

	tlsConfig, err := newTLSConfig(options.CAFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the CA certificates of Valkey: %w", err)
	}

	valkeyClient, err := valkey.NewClient(valkey.ClientOption{
		InitAddress:       []string{options.Address},
		ClientName:        clientName,
		Password:          strings.TrimSpace(string(password)),
		TLSConfig:         tlsConfig,
		Dialer:            net.Dialer{Timeout: connectionTimeout},
		ConnWriteTimeout:  connectionTimeout,
		RetryDelay:        retryAtOnce,
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if valkeyClient == nil {
		return nil, fmt.Errorf("failed to create the client of Valkey: %w", err)
	}

	if err != nil {
		klog.ErrorS(err, "Failed to connect to Valkey: the groups commit with no lock until Valkey answers")
	}

	client := &Client{
		valkey: valkeyClient,
		ttl:    options.TTL,
	}

	return client, nil
}

// newTLSConfig returns the TLS configuration that trusts the CA certificates of caFile, or nil for no file.
func newTLSConfig(caFile string) (*tls.Config, error) {
	if caFile == "" {
		return nil, nil
	}

	data, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %w", caFile, err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("the file %s has no PEM certificate", caFile)
	}

	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
	}

	return config, nil
}

// retryAtOnce tries a command again at once after a network error, at most connectionRetries times.
func retryAtOnce(attempts int, _ valkey.Completed, _ error) time.Duration {
	if attempts > connectionRetries {
		return -1
	}

	return 0
}

// skip makes the client send no command for skipTime, after an error of Valkey.
func (c *Client) skip() {
	c.skipUntil.Store(time.Now().Add(skipTime).UnixNano())
}

// Close closes the connections to Valkey.
func (c *Client) Close() {
	c.valkey.Close()
}

// Key returns the key of the lock of the groups of resource in database: its value is the token of the holder.
func Key(database, resource string) string {
	return keysOf(database, resource) + "lock"
}

// keysOf returns the start of the keys of the lock of the groups of resource in database.
func keysOf(database, resource string) string {
	return keyPrefix + database + "/" + resource + "/"
}

// Lock returns the lock of the groups of resource in database: two installs on one Valkey use two databases.
func (c *Client) Lock(database, resource string) *Lock {
	RegisterMetrics()

	prefix := keysOf(database, resource)

	return &Lock{
		client:          c,
		resource:        resource,
		key:             Key(database, resource),
		queueKey:        prefix + "queue",
		seenKey:         prefix + "seen",
		ticketsKey:      prefix + "tickets",
		wakePrefix:      prefix + "wake/",
		waitDuration:    lockWait.WithLabelValues(resource),
		holdDuration:    lockHold.WithLabelValues(resource),
		fallbacks:       lockFallbacks.WithLabelValues(resource),
		releaseFailures: lockReleaseFailures.WithLabelValues(resource),
		expired:         lockExpired.WithLabelValues(resource),
	}
}
