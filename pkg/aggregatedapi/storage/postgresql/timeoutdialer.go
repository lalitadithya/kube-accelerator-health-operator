package postgresql

import (
	"context"
	"fmt"
	"net"
	"time"
)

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
