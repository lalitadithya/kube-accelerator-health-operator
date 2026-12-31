package postgresql

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	"k8s.io/klog/v2"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// listener is the LISTEN connection of one watch.
type listener struct {
	// conn is the LISTEN connection.
	conn *pq.ListenerConn

	// notified holds one signal when a notification came after the last wait.
	notified chan struct{}

	// notifiedRevision is the newest revision of the notifications.
	notifiedRevision atomic.Int64

	// unreadNotification tells that a notification came with no revision in its payload.
	unreadNotification atomic.Bool

	// lost closes when the connection ends.
	lost chan struct{}
}

// forward keeps the newest revision of the notifications, signals each one in notified, and closes lost at the end.
func (l *listener) forward(notifications <-chan *pq.Notification) {
	for notification := range notifications {
		revision, err := strconv.ParseInt(notification.Extra, 10, 64)

		switch {
		case err != nil:
			l.unreadNotification.Store(true)
		case revision > l.notifiedRevision.Load():
			l.notifiedRevision.Store(revision)
		}

		select {
		case l.notified <- struct{}{}:
		default:
		}
	}

	close(l.lost)
}

// notifiedAfter reports whether a notification came for a revision after last, or with no revision since the last call.
func (l *listener) notifiedAfter(last int64) bool {
	return l.notifiedRevision.Load() > last || l.unreadNotification.Swap(false)
}

// lostError returns the error of the end of the connection. Call it only after lost closes.
func (l *listener) lostError() error {
	if err := l.conn.Err(); err != nil {
		return fmt.Errorf("the LISTEN connection ended: %w", err)
	}

	return fmt.Errorf("the LISTEN connection ended: %w", sharederrors.ErrUnavailable)
}

// ping sends an empty query on the connection, and closes the connection when no answer comes within timeout.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/changestream.go: PostgreSQLChangeStreamWatcher.listenLoop
func (l *listener) ping(timeout time.Duration) error {
	deadline := time.AfterFunc(timeout, l.closeConn)
	defer deadline.Stop()

	if err := l.conn.Ping(); err != nil {
		return fmt.Errorf("failed to ping the LISTEN connection: %w", err)
	}

	return nil
}

// closeConn closes the connection, which ends its notifications.
func (l *listener) closeConn() {
	if err := l.conn.Close(); err != nil {
		klog.V(4).InfoS("Failed to close a LISTEN connection", "err", err)
	}
}

// close closes the connection, and waits for the end of forward.
func (l *listener) close() {
	l.closeConn()
	<-l.lost
}
