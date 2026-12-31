package postgresql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/postgresql/postgresqltest"
)

// The spec of an idle watch.
const (
	// idleTime is the time of the idle watch: it is shorter than keepaliveInterval, so the watch sends no ping.
	idleTime = 3 * time.Second

	// startQueries are the statements of the start of a watch: the current revision of the store, and the first read.
	startQueries = 2
)

// shortKeepalive is the wait of an idle watch before its ping in the spec of a frozen server.
const shortKeepalive = 300 * time.Millisecond

// expectExpired checks that the next event of the watch is the ERROR event Expired (410), and that the watch ends.
func expectExpired(watcher watch.Interface) {
	GinkgoHelper()

	event := nextEvent(watcher)
	Expect(event.Type).To(Equal(watch.Error), "%v", event.Object)
	Expect(event.Object).To(And(
		HaveField("Code", BeEquivalentTo(http.StatusGone)),
		HaveField("Reason", metav1.StatusReasonExpired),
	))
	Eventually(watcher.ResultChan()).Should(BeClosed())
}

// listenerOf returns the process ID of the LISTEN connection of the driver, once the connection listens.
func listenerOf(ctx context.Context, driver *Driver) int {
	GinkgoHelper()

	var pid int

	listen := "LISTEN " + pq.QuoteIdentifier(driver.channel)

	Eventually(ctx, func() error {
		return server.Admin().
			QueryRowContext(ctx, "SELECT pid FROM pg_stat_activity WHERE query = $1", listen).
			Scan(&pid)
	}).Should(Succeed())

	return pid
}

// terminate ends the PostgreSQL process of pid, as an operator or a failover does.
func terminate(ctx context.Context, pid int) {
	GinkgoHelper()

	var terminated bool

	err := server.Admin().
		QueryRowContext(ctx, "SELECT pg_terminate_backend($1)", pid).
		Scan(&terminated)
	Expect(err).NotTo(HaveOccurred())
	Expect(terminated).To(BeTrue())
}

// queryCounter is a connector that counts the statements of its connections.
type queryCounter struct {
	driver.Connector

	// queries counts the statements.
	queries atomic.Int64
}

// Connect implements driver.Connector.
func (c *queryCounter) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to connect: %w", err)
	}

	return &countedConn{Conn: conn, counter: c}, nil
}

// countedConn is a connection that counts its statements in its queryCounter.
type countedConn struct {
	driver.Conn

	// counter counts the statements.
	counter *queryCounter
}

// QueryContext implements driver.QueryerContext, and counts the query.
func (c *countedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.counter.queries.Add(1)

	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, errors.New("the connection has no QueryContext")
	}

	rows, err := queryer.QueryContext(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to query: %w", err)
	}

	return rows, nil
}

// ExecContext implements driver.ExecerContext, and counts the statement.
func (c *countedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.counter.queries.Add(1)

	execer, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, errors.New("the connection has no ExecContext")
	}

	result, err := execer.ExecContext(ctx, query, args)
	if err != nil {
		return nil, fmt.Errorf("failed to execute: %w", err)
	}

	return result, nil
}

// BeginTx implements driver.ConnBeginTx.
func (c *countedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	beginner, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, errors.New("the connection has no BeginTx")
	}

	tx, err := beginner.BeginTx(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to begin: %w", err)
	}

	return tx, nil
}

// countedClient returns a client of the server of the suite whose pool counts its statements, until the spec ends.
func countedClient() (*Client, *queryCounter) {
	GinkgoHelper()

	connector, err := pq.NewConnector(client.dataSource)
	Expect(err).NotTo(HaveOccurred())

	counter := &queryCounter{Connector: connector}
	countedDB := sql.OpenDB(counter)
	DeferCleanup(countedDB.Close)

	counted := &Client{
		db:         countedDB,
		dataSource: client.dataSource,
		timeout:    clientTimeout,
		statements: statements,
	}

	return counted, counter
}

var _ = Describe("The PostgreSQL driver with a LISTEN connection", func() {
	It("waits for a notification with no read: an idle watch sends no statement, and a write wakes it at once",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			counted, counter := countedClient()
			store, _ := newHistory(ctx, counted, schemaName)
			writer, _ := newHistory(ctx, client, schemaName)

			_, start := createReport(ctx, writer, time.Now())
			queriesBefore := counter.queries.Load()
			watcher := watchFrom(ctx, store, start)

			Eventually(counter.queries.Load).Should(BeNumerically(">=", queriesBefore+startQueries))
			queriesAtWait := counter.queries.Load()
			Consistently(counter.queries.Load).
				WithTimeout(idleTime).
				Should(Equal(queriesAtWait))

			written := time.Now()
			name, _ := createReport(ctx, writer, time.Now())

			Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", name))
			Expect(time.Since(written)).To(BeNumerically("<", time.Second))
			Expect(counter.queries.Load()).To(BeNumerically("<=", queriesAtWait+2))
		})

	It("reads no events for a notification of a revision that the watch sent", func(ctx SpecContext) {
		schemaName := server.NewSchema()
		counted, counter := countedClient()
		store, driver := newHistory(ctx, counted, schemaName)
		writer, _ := newHistory(ctx, client, schemaName)

		_, start := createReport(ctx, writer, time.Now())
		watcher := watchFrom(ctx, store, start)
		name, sent := createReport(ctx, writer, time.Now())
		Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", name))

		queriesAtWait := counter.queries.Load()
		Consistently(counter.queries.Load).
			WithTimeout(time.Second).
			Should(Equal(queriesAtWait))

		_, err := server.Admin().ExecContext(ctx, "SELECT pg_notify($1, $2)", driver.channel, fmt.Sprint(sent))
		Expect(err).NotTo(HaveOccurred())
		Consistently(counter.queries.Load).
			WithTimeout(time.Second).
			Should(Equal(queriesAtWait))
	})

	It("listens again when its LISTEN connection ends, and sends the writes after its last revision",
		func(ctx SpecContext) {
			store, driver := newHistory(ctx, client, server.NewSchema())
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)

			terminate(ctx, listenerOf(ctx, driver))
			_, next := createReport(ctx, store, time.Now())

			event := nextEvent(watcher)
			Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)
			Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(next)))
		},
	)

	It("pings an idle LISTEN connection, and listens again after the frozen server answers again",
		func(ctx SpecContext) {
			frozenServer, err := postgresqltest.Start(ctx, postgresqltest.Options{})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(frozenServer.Stop)

			frozenOptions := clientOptions(frozenServer.SSLMode, shortTimeout)
			frozenClient, err := Connect(ctx, frozenServer.URI, frozenOptions)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(frozenClient.Close()).To(Succeed()) })

			store, driver := newHistory(ctx, frozenClient, frozenServer.NewSchema())
			driver.keepalive = shortKeepalive
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)

			Consistently(watcher.ResultChan()).
				WithTimeout(3 * shortKeepalive).
				ShouldNot(Receive())

			Expect(frozenServer.Pause(ctx)).To(Succeed())

			paused := true

			DeferCleanup(func(ctx SpecContext) {
				if paused {
					Expect(frozenServer.Unpause(ctx)).To(Succeed())
				}
			})

			Consistently(watcher.ResultChan()).
				WithTimeout(3*shortKeepalive + shortTimeout).
				ShouldNot(Receive())
			Expect(frozenServer.Unpause(ctx)).To(Succeed())

			paused = false
			_, next := createReport(ctx, store, time.Now())

			event := nextEvent(watcher)
			Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)
			Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(next)))
		})

	It("ends the watch with 410 Expired at an event that the driver does not write: a gap of the revisions",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newHistory(ctx, client, schemaName)
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)

			current, err := driver.Revision(ctx)
			Expect(err).NotTo(HaveOccurred())

			foreignEvent := `INSERT INTO ` + table(schemaName, eventsSuffix) +
				` (revision, key, value) VALUES ($1, '\x2f', '\x7b7d')`
			_, err = server.Admin().ExecContext(ctx, foreignEvent, current+2)
			Expect(err).NotTo(HaveOccurred())

			_, err = server.Admin().ExecContext(ctx, "SELECT pg_notify($1, '')", driver.channel)
			Expect(err).NotTo(HaveOccurred())
			expectExpired(watcher)
		})
})
