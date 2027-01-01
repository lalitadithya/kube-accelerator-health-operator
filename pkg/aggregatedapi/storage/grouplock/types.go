package grouplock

import (
	"time"
)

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

// The starts of the replies of Valkey that refuse the credentials of a client.
const (
	// wrongPassReply refuses the password of the user.
	wrongPassReply = "WRONGPASS"
	// noAuthReply refuses a client that sends no password.
	noAuthReply = "NOAUTH"
)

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

// queuePoll is the timeout of the wait of a waiter for its wake-up in Valkey, after which it tries again.
const queuePoll = 50 * time.Millisecond

// valkeyTick is the step in which Valkey ends a blocked command at its timeout: 1/hz, with the default hz of 10.
const valkeyTick = 100 * time.Millisecond

// wakeTimeout is the longest wait of a client for the end of the wait of a wake-up.
const wakeTimeout = queuePoll + valkeyTick + commandTimeout

// staleTime is the time with no try after which the first waiter leaves the queue: twice the gap of a live waiter.
const staleTime = 2 * wakeTimeout
