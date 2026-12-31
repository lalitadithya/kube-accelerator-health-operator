package postgresql

import (
	"database/sql"
	"net/url"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql/postgresqltest"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// readOnlyUser is a user whose sessions are read-only, as on a standby.
const readOnlyUser = "read_only_user"

// startDelay is the time with no answer of the server before the first connection of a client can work.
const startDelay = 2 * time.Second

// counterWait is the wait of a write for the counter: its commit starts after the half of its timeout.
const counterWait = shortTimeout / 2

// pausedServer returns a new server that answers no command until the spec unpauses it or ends.
func pausedServer(ctx SpecContext) (*postgresqltest.Server, func()) {
	GinkgoHelper()

	paused, err := postgresqltest.Start(ctx, postgresqltest.Options{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(paused.Stop)

	Expect(paused.Pause(ctx)).To(Succeed())

	stillPaused := true
	unpause := func() {
		Expect(paused.Unpause(ctx)).To(Succeed())

		stillPaused = false
	}

	DeferCleanup(func(ctx SpecContext) {
		if stillPaused {
			Expect(paused.Unpause(ctx)).To(Succeed())
		}
	})

	return paused, unpause
}

var _ = Describe("The client of PostgreSQL", func() {
	It("fails a write whose commit waits for a synchronous standby past the timeout of the write, and hides the write",
		func(ctx SpecContext) {
			primary, err := postgresqltest.Start(ctx, postgresqltest.Options{})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(primary.Stop)

			primaryClient, err := Connect(ctx, primary.URI, clientOptions(primary.SSLMode, shortTimeout))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(primaryClient.Close()).To(Succeed()) })

			schemaName := primary.NewSchema()
			store, driver := newStore(ctx, primaryClient, schemaName)
			createPod(ctx, store, "a")

			for _, statement := range []string{
				"ALTER SYSTEM SET synchronous_standby_names = 'absent_standby'",
				"SELECT pg_reload_conf()",
			} {
				_, err := primary.Admin().ExecContext(ctx, statement)
				Expect(err).NotTo(HaveOccurred())
			}

			Eventually(ctx, func(g Gomega) {
				var standbys string

				query := "SELECT current_setting('synchronous_standby_names')"
				g.Expect(primaryClient.db.QueryRowContext(ctx, query).Scan(&standbys)).To(Succeed())
				g.Expect(standbys).To(Equal("absent_standby"))
			}).WithTimeout(eventuallyTimeout).Should(Succeed())

			counterHolder, err := primary.Admin().BeginTx(ctx, nil)
			Expect(err).NotTo(HaveOccurred())

			_, err = counterHolder.ExecContext(
				ctx,
				"SELECT revision FROM "+table(schemaName, sharedtypes.MetaSuffix)+" FOR UPDATE",
			)
			Expect(err).NotTo(HaveOccurred())

			written := make(chan error, 1)

			go func() {
				defer GinkgoRecover()

				_, err := driver.Write(ctx, "/pods/ns/b", []byte("{}"), 0)
				written <- err
			}()

			Consistently(written).WithTimeout(counterWait).ShouldNot(Receive())
			Expect(counterHolder.Rollback()).To(Succeed())
			Eventually(written).WithTimeout(eventuallyTimeout).Should(Receive(HaveOccurred()))

			var visible int

			err = primary.Admin().
				QueryRowContext(ctx, "SELECT count(*) FROM "+driver.objects+" WHERE key = $1", []byte("/pods/ns/b")).
				Scan(&visible)
			Expect(err).NotTo(HaveOccurred())
			Expect(visible).To(BeZero())
		})

	It("ends the start of a connection to a frozen server after the connect timeout, before the operation timeout",
		func(ctx SpecContext) {
			frozen, _ := pausedServer(ctx)

			options := clientOptions(frozen.SSLMode, clientTimeout)
			options.ConnectTimeout = shortTimeout

			started := time.Now()
			_, err := Connect(ctx, frozen.URI, options)
			Expect(err).To(HaveOccurred())
			Expect(time.Since(started)).To(BeNumerically("<", clientTimeout/2))
		})

	It("tries the first connection again until the server answers, within the start timeout", func(ctx SpecContext) {
		delayed, unpause := pausedServer(ctx)

		options := clientOptions(delayed.SSLMode, shortTimeout)
		options.StartTimeout = eventuallyTimeout

		connected := make(chan *Client, 1)
		failed := make(chan error, 1)

		go func() {
			defer GinkgoRecover()

			delayedClient, err := Connect(ctx, delayed.URI, options)
			if err != nil {
				failed <- err

				return
			}

			connected <- delayedClient
		}()

		Consistently(failed).WithTimeout(startDelay).ShouldNot(Receive())
		unpause()

		var delayedClient *Client

		Eventually(connected).WithTimeout(eventuallyTimeout).Should(Receive(&delayedClient))
		Expect(delayedClient.Close()).To(Succeed())
	})

	It("closes its idle connections after a lost connection, so that one call only waits for a frozen server",
		func(ctx SpecContext) {
			uri, err := url.Parse(server.URI)
			Expect(err).NotTo(HaveOccurred())

			proxy, err := postgresqltest.StartProxy(ctx, uri.Host)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(proxy.Close)

			uri.Host = proxy.Address()
			proxiedClient, err := Connect(ctx, uri.String(), clientOptions(server.SSLMode, shortTimeout))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(proxiedClient.Close()).To(Succeed()) })

			driver, err := Open(ctx, proxiedClient, server.NewSchema(), "pods", groupOptions(proxiedClient))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(driver.Close)

			var held []*sql.Conn

			for range 3 {
				conn, err := proxiedClient.db.Conn(ctx)
				Expect(err).NotTo(HaveOccurred())

				held = append(held, conn)
			}

			for _, conn := range held {
				Expect(conn.Close()).To(Succeed())
			}

			Expect(proxiedClient.db.Stats().Idle).To(BeNumerically(">=", len(held)))
			proxy.Freeze()

			var failures int

			for range len(held) {
				if _, err := driver.Revision(ctx); err != nil {
					failures++
				}
			}

			Expect(failures).To(Equal(1))
		})

	It("refuses a connection to a server whose sessions are read-only, as on a standby or an old primary",
		func(ctx SpecContext) {
			roleSetup := []string{
				"CREATE ROLE " + pq.QuoteIdentifier(readOnlyUser) + " LOGIN PASSWORD " + pq.QuoteLiteral(userPassword),
				"ALTER ROLE " + pq.QuoteIdentifier(readOnlyUser) + " SET default_transaction_read_only = on",
			}

			for _, statement := range roleSetup {
				_, err := server.Admin().ExecContext(ctx, statement)
				Expect(err).NotTo(HaveOccurred())
			}

			uri := userURI(server, readOnlyUser, userPassword)
			_, err := Connect(ctx, uri, clientOptions(server.SSLMode, clientTimeout))
			Expect(err).To(MatchError(ContainSubstring("session is read-only")))
		})
})
