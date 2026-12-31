package grouplock

import (
	"context"
	"strconv"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/grouplock/valkeytest"
)

// The load of the spec of the holds of several apiservers.
const (
	// apiservers is the number of the clients, one for each apiserver.
	apiservers = 3

	// holdersPerAPIServer is the number of the holders of each client.
	holdersPerAPIServer = 2

	// holdsPerHolder is the number of the holds of each holder.
	holdsPerHolder = 15

	// holdTime is the time of each hold.
	holdTime = time.Millisecond
)

// shortTTL is the TTL of the spec of a lock that its holder does not release.
const shortTTL = 500 * time.Millisecond

// queueWaiters is the number of the waiters of the spec of the order of the queue.
const queueWaiters = 4

// slowAnswer is the wait of a command of the spec of a slow answer: one CPU period of a pod that its quota throttles.
const slowAnswer = 100 * time.Millisecond

// pastDeadline is a context whose deadline passed before its timer ended it, as on a busy host.
type pastDeadline struct {
	context.Context
}

// Deadline returns a deadline that passed.
func (pastDeadline) Deadline() (time.Time, bool) {
	return time.Now().Add(-time.Millisecond), true
}

// startServer starts a Valkey of its own for a spec with the options, and removes it at the end of the spec.
func startServer(ctx context.Context, opts valkeytest.Options) *valkeytest.Server {
	GinkgoHelper()

	ownServer, err := valkeytest.Start(ctx, opts)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(ownServer.Stop)

	return ownServer
}

// queueLength returns the number of the waiters in the queue of the lock in the Valkey of valkeyServer.
func queueLength(ctx context.Context, valkeyServer *valkeytest.Server, lock *Lock) func() int64 {
	return func() int64 {
		GinkgoHelper()

		valkeyClient := valkeyServer.Client()

		length, err := valkeyClient.Do(ctx, valkeyClient.B().Zcard().Key(lock.queueKey).Build()).AsInt64()
		Expect(err).NotTo(HaveOccurred())

		return length
	}
}

// addStoppedWaiter puts the waiter first in the queue of the lock, with its last try at tried.
func addStoppedWaiter(ctx context.Context, lock *Lock, waiter string, tried time.Time) {
	GinkgoHelper()

	valkeyClient := server.Client()

	queued := valkeyClient.B().
		Zadd().
		Key(lock.queueKey).
		ScoreMember().
		ScoreMember(0, waiter).
		Build()
	Expect(valkeyClient.Do(ctx, queued).Error()).To(Succeed())

	seen := valkeyClient.B().
		Hset().
		Key(lock.seenKey).
		FieldValue().
		FieldValue(waiter, strconv.FormatInt(tried.UnixMilli(), 10)).
		Build()
	Expect(valkeyClient.Do(ctx, seen).Error()).To(Succeed())
}

// pauseWrites makes the Valkey of the suite hold each write and each script, until unpauseWrites or the spec ends.
func pauseWrites(ctx context.Context) {
	GinkgoHelper()

	valkeyClient := server.Client()
	pause := valkeyClient.B().
		ClientPause().
		Timeout(time.Minute.Milliseconds()).
		Write().
		Build()

	Expect(valkeyClient.Do(ctx, pause).Error()).To(Succeed())
	DeferCleanup(unpauseWrites)
}

// unpauseWrites lets the Valkey of the suite run the writes and the scripts that it holds.
func unpauseWrites(ctx context.Context) error {
	valkeyClient := server.Client()

	return valkeyClient.Do(ctx, valkeyClient.B().ClientUnpause().Build()).Error()
}

// tryAcquire returns the hold of a take of the lock, or nil with no hold.
func tryAcquire(ctx context.Context, lock *Lock) func() *Hold {
	return func() *Hold {
		GinkgoHelper()

		hold, err := lock.Acquire(ctx)
		Expect(err).NotTo(HaveOccurred())

		return hold
	}
}

var _ = Describe("The lock of the groups of a resource", func() {
	It("gives the lock to one hold at a time, also with the holders of several apiservers", func(ctx SpecContext) {
		database := newDatabase()

		var (
			mu      sync.Mutex
			holders int
			most    int
			wg      sync.WaitGroup
		)

		for range apiservers {
			lock := newClient(time.Second).Lock(database, "pods")

			for range holdersPerAPIServer {
				wg.Go(func() {
					defer GinkgoRecover()

					for range holdsPerHolder {
						hold := acquire(ctx, lock)

						mu.Lock()
						holders++
						most = max(most, holders)
						mu.Unlock()

						time.Sleep(holdTime)

						mu.Lock()
						holders--
						mu.Unlock()

						hold.Release(ctx)
					}
				})
			}
		}

		wg.Wait()

		Expect(most).To(Equal(1))
	})

	It("frees a lock at its TTL when its holder stops, and a later release leaves the lock of the next hold",
		func(ctx SpecContext) {
			lock := newClient(shortTTL).Lock(newDatabase(), "pods")
			stopped := acquire(ctx, lock)

			started := time.Now()
			next := acquire(ctx, lock)
			Expect(time.Since(started)).To(BeNumerically(">=", shortTTL/2), "the next hold waits for the TTL")

			stopped.Release(ctx)
			Expect(holderOf(ctx, lock)).To(Equal(next.token))

			next.Release(ctx)
			Expect(holderOf(ctx, lock)).To(BeEmpty())
		})

	It("gives the lock to the waiters of the queue in the order of their first tries", func(ctx SpecContext) {
		lock := newClient(time.Minute).Lock(newDatabase(), "pods")
		holder := acquire(ctx, lock)
		order := make(chan int, queueWaiters)

		for waiter := range queueWaiters {
			go func() {
				defer GinkgoRecover()

				hold := acquire(ctx, lock)
				order <- waiter

				hold.Release(ctx)
			}()

			Eventually(queueLength(ctx, server, lock)).Should(Equal(int64(waiter + 1)))
		}

		holder.Release(ctx)

		for waiter := range queueWaiters {
			Eventually(order).Should(Receive(Equal(waiter)))
		}
	})

	It("keeps a free lock for the first waiter of the queue until that waiter has no try for the stale time, also "+
		"with a long TTL",
		func(ctx SpecContext) {
			lock := newClient(time.Minute).Lock(newDatabase(), "pods")
			addStoppedWaiter(ctx, lock, "first", time.Now())

			started := time.Now()
			hold := acquire(ctx, lock)
			waited := time.Since(started)

			Expect(waited).To(BeNumerically(">=", staleTime/2), "the lock waits for the first waiter")
			Expect(waited).To(BeNumerically("<", 10*staleTime), "the stale time, not the TTL, ends the wait")

			hold.Release(ctx)
		})

	It("passes over a waiter that left the queue at the end of its group and a waiter that stopped to try, at the "+
		"release",
		func(ctx SpecContext) {
			lock := newClient(time.Minute).Lock(newDatabase(), "pods")
			holder := acquire(ctx, lock)

			addStoppedWaiter(ctx, lock, "stopped", time.Now().Add(-time.Minute))

			leftCtx, cancel := context.WithTimeout(ctx, staleTime)
			DeferCleanup(cancel)

			left, err := lock.Acquire(leftCtx)
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(left).To(BeNil())

			waiting := make(chan *Hold, 1)

			go func() {
				defer GinkgoRecover()

				waiting <- acquire(ctx, lock)
			}()

			Eventually(queueLength(ctx, server, lock)).Should(Equal(int64(1)))

			released := time.Now()
			holder.Release(ctx)

			var hold *Hold

			Eventually(waiting).Should(Receive(&hold))
			Expect(time.Since(released)).To(BeNumerically("<", staleTime/2), "no stale waiter delays the waiter")

			hold.Release(ctx)
		})

	It("returns the error of the deadline of a group whose deadline passed before the timer of its context ended it, "+
		"and starts no skip",
		func(ctx SpecContext) {
			lock := newClient(time.Minute).Lock(newDatabase(), "pods")

			hold, err := lock.Acquire(pastDeadline{Context: ctx})
			Expect(err).To(MatchError(context.DeadlineExceeded))
			Expect(hold).To(BeNil())

			acquire(ctx, lock).Release(ctx)
		})

	It("commits with no lock within one command timeout when Valkey does not answer, with no second command to leave "+
		"the queue, and sends no command for the skip time",
		func(ctx SpecContext) {
			ownServer := startServer(ctx, valkeytest.Options{})
			lock := clientOf(Options{
				Address:      ownServer.Address,
				PasswordFile: passwordFile(ownServer.Password),
				TTL:          time.Second,
			}).Lock(newDatabase(), "pods")
			acquire(ctx, lock).Release(ctx)

			Expect(ownServer.Pause(ctx)).To(Succeed())

			started := time.Now()
			Expect(tryAcquire(ctx, lock)()).To(BeNil(), "the group commits with no lock")
			Expect(time.Since(started)).To(BeNumerically("<", 2*commandTimeout), "one command timeout, and no leave")
			fellBack := time.Now()

			Expect(ownServer.Unpause(ctx)).To(Succeed())

			skipped := time.Now()
			Expect(tryAcquire(ctx, lock)()).To(BeNil(), "no command in the skip time, also with Valkey back")
			Expect(time.Since(skipped)).To(BeNumerically("<", commandTimeout), "no wait for Valkey")

			var hold *Hold

			Eventually(func() *Hold {
				hold = tryAcquire(ctx, lock)()

				return hold
			}).ShouldNot(BeNil())
			Expect(time.Since(fellBack)).To(BeNumerically(">=", skipTime/2), "the skip time ends the skip")

			hold.Release(ctx)
		})

	It("takes the lock when the answer of Valkey comes after about 100 ms, as in a pod that its CPU quota throttles",
		func(ctx SpecContext) {
			lock := newClient(time.Second).Lock(newDatabase(), "pods")
			acquire(ctx, lock).Release(ctx)

			pauseWrites(ctx)

			holds := make(chan *Hold, 1)

			go func() {
				defer GinkgoRecover()

				holds <- tryAcquire(ctx, lock)()
			}()

			time.Sleep(slowAnswer)
			Expect(holds).NotTo(Receive(), "the group still waits for the answer of Valkey")
			Expect(unpauseWrites(ctx)).To(Succeed())

			var hold *Hold

			Eventually(holds).Should(Receive(&hold))
			Expect(hold).NotTo(BeNil(), "the group takes the lock, and does not commit with no lock")

			hold.Release(ctx)
		})

	It("authenticates with the password of its file: with another password, each group commits with no lock",
		func(ctx SpecContext) {
			lock := clientOf(Options{
				Address:      server.Address,
				PasswordFile: passwordFile("another-password"),
				TTL:          time.Second,
			}).Lock(newDatabase(), "pods")

			Expect(tryAcquire(ctx, lock)()).To(BeNil())
			Expect(holderOf(ctx, lock)).To(BeEmpty())
		})
})
