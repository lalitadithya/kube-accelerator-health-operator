// Package grouplock gives the groups of writes of a resource a lock in Valkey, so that the apiservers take turns.
//
// With no lock, the committers of all apiservers increment the counter of a resource at the same time, and MongoDB
// aborts all but one. With the lock, one group of a resource runs its transaction at a time, until its majority commit.
//
// The lock is best effort. The counter stays in the transaction, so two holders give only a conflict and a retry,
// never a wrong revision. Thus the lock needs no fence, no persistence and no high availability.
//
// A waiter enters a queue in the order of its first try. A script gives the lock only to the first waiter, and drops a
// first waiter with no try for staleTime. The release deletes the lock only for its token, and wakes the first waiter.
// Valkey frees the lock of a stopped holder at the TTL.
//
// When Valkey does not answer a command in commandTimeout, or a wait in wakeTimeout, the group commits with no lock.
// It sends no command to leave the queue, and the client sends none for skipTime. It uses a password, and can use TLS.
package grouplock
