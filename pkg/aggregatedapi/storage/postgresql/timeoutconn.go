package postgresql

import (
	"fmt"
	"net"
	"time"
)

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
