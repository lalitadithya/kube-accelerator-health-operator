package postgresql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql/postgresqltest"
)

// The size of the spec of the boundary of a list and a watch.
const (
	// boundaryWriters is the number of the writers of other apiservers.
	boundaryWriters = 3

	// boundaryWrites is the number of the writes before the list, before the watch, and after the start of the watch.
	boundaryWrites = 30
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
	It("sends each write between a list and a watch from the revision of the list once, and misses none, while the "+
		"writers of other apiservers write",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newStore(ctx, client, schemaName)

			var (
				mu      sync.Mutex
				created = map[string]bool{}
				stop    atomic.Bool
				wg      sync.WaitGroup
			)

			count := func() int {
				mu.Lock()
				defer mu.Unlock()

				return len(created)
			}

			for i := range boundaryWriters {
				writer, _ := newStore(ctx, connect(ctx), schemaName)

				wg.Go(func() {
					defer GinkgoRecover()

					for j := 0; !stop.Load(); j++ {
						name := fmt.Sprintf("w%d-%04d", i, j)
						createPod(ctx, writer, name)

						mu.Lock()
						created[name] = true
						mu.Unlock()
					}
				})
			}

			Eventually(count).Should(BeNumerically(">=", boundaryWrites))

			list := &example.PodList{}
			listOptions := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
			Expect(store.GetList(ctx, "/pods/", listOptions, list)).To(Succeed())
			start := revisionOf(list.ResourceVersion)

			listed := count()
			Eventually(count).Should(BeNumerically(">=", listed+boundaryWrites))

			watcher := watchFrom(ctx, store, start)

			watched := count()
			Eventually(count).Should(BeNumerically(">=", watched+boundaryWrites))
			stop.Store(true)
			wg.Wait()

			last, err := driver.Revision(ctx)
			Expect(err).NotTo(HaveOccurred())

			names := map[string]bool{}
			for i := range list.Items {
				names[list.Items[i].Name] = true
			}

			for revision := start + 1; revision <= last; revision++ {
				event := nextEvent(watcher)
				Expect(event.Type).To(Equal(watch.Added))
				Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(revision)))

				pod, ok := event.Object.(*example.Pod)
				Expect(ok).To(BeTrue())
				Expect(names).NotTo(HaveKey(pod.Name), "the list and the watch both have a write")
				names[pod.Name] = true
			}

			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())
			Expect(names).To(Equal(created))
		})

	It("sends DELETED, then ADDED, for a delete and a create of the same name", func(ctx SpecContext) {
		store, _ := newStore(ctx, client, server.NewSchema())
		createPod(ctx, store, "a")
		watcher := watchFrom(ctx, store, listAll(ctx, store))

		err := store.Delete(
			ctx,
			"/pods/ns/a",
			&example.Pod{},
			nil,
			storage.ValidateAllObjectFunc,
			nil,
			storage.DeleteOptions{},
		)
		Expect(err).NotTo(HaveOccurred())

		again := createPod(ctx, store, "a")

		Expect(nextEvent(watcher)).To(And(
			HaveField("Type", watch.Deleted),
			HaveField("Object", HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(again-1))),
		))
		Expect(nextEvent(watcher)).To(And(
			HaveField("Type", watch.Added),
			HaveField("Object", HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(again))),
		))
	})

	It("waits for a notification with no read: an idle watch sends no statement, and a write wakes it at once",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			counted, counter := countedClient()
			store, _ := newStore(ctx, counted, schemaName)
			writer, _ := newStore(ctx, client, schemaName)

			start := createPod(ctx, writer, "a")
			queriesBefore := counter.queries.Load()
			watcher := watchFrom(ctx, store, start)

			Eventually(counter.queries.Load).Should(BeNumerically(">=", queriesBefore+startQueries))
			queriesAtWait := counter.queries.Load()
			Consistently(counter.queries.Load).
				WithTimeout(idleTime).
				Should(Equal(queriesAtWait))

			written := time.Now()
			createPod(ctx, writer, "b")

			Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", "b"))
			Expect(time.Since(written)).To(BeNumerically("<", time.Second))
			Expect(counter.queries.Load()).To(BeNumerically("<=", queriesAtWait+2))
		})

	It("reads no events for a notification of a revision that the watch sent", func(ctx SpecContext) {
		schemaName := server.NewSchema()
		counted, counter := countedClient()
		store, driver := newStore(ctx, counted, schemaName)
		writer, _ := newStore(ctx, client, schemaName)

		watcher := watchFrom(ctx, store, createPod(ctx, writer, "a"))
		sent := createPod(ctx, writer, "b")
		Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", "b"))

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
			store, driver := newStore(ctx, client, server.NewSchema())
			watcher := watchFrom(ctx, store, createPod(ctx, store, "a"))

			terminate(ctx, listenerOf(ctx, driver))
			next := createPod(ctx, store, "b")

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

			store, driver := newStore(ctx, frozenClient, frozenServer.NewSchema())
			driver.keepalive = shortKeepalive
			watcher := watchFrom(ctx, store, createPod(ctx, store, "a"))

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
			next := createPod(ctx, store, "b")

			event := nextEvent(watcher)
			Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)
			Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(next)))
		})

	It("ends the watch with 410 Expired when the retention deleted the events after its revision", func(ctx SpecContext) {
		store, driver := newStore(ctx, client, server.NewSchema())
		start := createPod(ctx, store, "a")
		createPod(ctx, store, "b")

		deleteAllEvents(ctx, driver)
		expectExpired(watchFrom(ctx, store, start))
	})

	It("ends the watch with 410 Expired at an event that the driver does not write: a gap of the revisions",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newStore(ctx, client, schemaName)
			watcher := watchFrom(ctx, store, createPod(ctx, store, "a"))

			current, err := driver.Revision(ctx)
			Expect(err).NotTo(HaveOccurred())

			foreignEvent := `INSERT INTO ` + table(schemaName, eventsSuffix) +
				` (revision, key, value, create_revision, prev_revision) VALUES ($1, '\x2f', '\x7b7d', $1, 0)`
			_, err = server.Admin().ExecContext(ctx, foreignEvent, current+2)
			Expect(err).NotTo(HaveOccurred())

			_, err = server.Admin().ExecContext(ctx, "SELECT pg_notify($1, '')", driver.channel)
			Expect(err).NotTo(HaveOccurred())
			expectExpired(watcher)
		})
})
