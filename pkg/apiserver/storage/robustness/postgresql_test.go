package robustness

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/conformance"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql/postgresqltest"
)

// The failures of a PostgreSQL server.
const (
	// serverPause is the time of a paused server: longer than the wait of an idle watch before its ping, with the ping.
	serverPause = 45 * time.Second

	// runApplication is the application_name of the clients of a run, which selects the connections of the failures.
	runApplication = "robustness-apiserver"

	// counterTable is the table of the counter of the revisions of the Pods, as the PostgreSQL driver keeps it.
	counterTable = "pods_meta"
)

// The connections of a run that the failures end, as conditions of pg_stat_activity.
const (
	// listenConnections are the LISTEN connections of the watches.
	listenConnections = "application_name = $1 AND query LIKE 'LISTEN %'"

	// transactionConnections are the other connections in a transaction, such as the writes that hold the counter.
	transactionConnections = "application_name = $1 AND xact_start IS NOT NULL AND query NOT LIKE 'LISTEN %'"
)

var _ = Describe("The storage layer on PostgreSQL with failures", Label("robustness"), Ordered, func() {
	var server *postgresqltest.Server

	BeforeAll(func(ctx SpecContext) {
		var err error

		server, err = postgresqltest.Start(ctx, postgresqltest.Options{Restartable: true})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(server.Stop)
		DeferCleanup(conformance.CheckCaches(cacheCheckPeriod))
	})

	DescribeTable("keeps dense revisions, exact watches, lists that are the fold of the events, and linearizable "+
		"reads and writes",
		func(ctx SpecContext, servers int) {
			runBackend := &postgresBackend{
				server: server,
				schema: server.NewSchema(),
			}

			checkRun(ctx, newRun(ctx, runBackend, servers))
		},
		Entry("with two apiservers on separate clients", 2),
	)
})

// postgresBackend is the PostgreSQL server of a run, with the new schema of the run.
type postgresBackend struct {
	// server is the server of the run, in a container that a restart keeps.
	server *postgresqltest.Server

	// schema is the new schema of the run.
	schema string
}

// open implements backend: a driver on a new client of the server, with the application_name of the run.
func (p *postgresBackend) open(ctx context.Context) mvcc.Driver {
	GinkgoHelper()

	uri := p.server.URI + "?application_name=" + runApplication

	statementsFile, err := postgresqltest.StatementsFile()
	Expect(err).NotTo(HaveOccurred())

	statements, err := postgresql.LoadStatements(statementsFile)
	Expect(err).NotTo(HaveOccurred())

	options := postgresql.ConnectOptions{
		SSLMode:            p.server.SSLMode,
		Timeout:            timeout(),
		ConnectTimeout:     timeout(),
		MaxOpenConnections: postgresql.DefaultMaxOpenConnections,
		MaxIdleConnections: postgresql.DefaultMaxIdleConnections,
		ConnectionLifetime: postgresql.DefaultConnectionLifetime,
		Statements:         statements,
	}

	client, err := postgresql.Connect(ctx, uri, options)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(client.Close()).To(Succeed()) })

	driver, err := postgresql.Open(ctx, client, p.schema, "pods", groupOptions())
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// waitHealthy implements backend: it waits until the server answers.
func (p *postgresBackend) waitHealthy(ctx context.Context) error {
	return p.server.WaitHealthy(ctx)
}

// unsent implements backend: a failed dial, or a server that refuses new connections, comes before the first statement.
func (p *postgresBackend) unsent(err error) bool {
	var (
		dialErr   *net.OpError
		serverErr *pq.Error
	)

	dialFailed := errors.As(err, &dialErr) && dialErr.Op == "dial"
	connectionRefused := errors.As(err, &serverErr) && serverErr.Code == pqerror.CannotConnectNow

	return dialFailed || connectionRefused
}

// faults implements backend: the failures of the server, in their order.
func (p *postgresBackend) faults() []fault {
	return []fault{
		{
			name:   "restart the container",
			inject: p.restart,
		},
		{
			name:   "terminate the LISTEN connections",
			inject: p.terminateListeners,
		},
		{
			name:   "terminate the connections in a transaction",
			inject: p.terminateTransactions,
		},
		{
			name:   "pause the container",
			inject: p.pause,
		},
		{
			name:   "abandon a transaction that holds the counter",
			inject: p.abandonCounter,
		},
	}
}

// restart kills the container, and starts it again with its data, as after a crash of the server.
func (p *postgresBackend) restart(ctx context.Context, _ *run) (string, error) {
	started := time.Now()

	if err := p.server.Restart(ctx); err != nil {
		return "", fmt.Errorf("failed to restart the server: %w", err)
	}

	return fmt.Sprintf("docker restart took %v", time.Since(started).Round(time.Millisecond)), nil
}

// terminateListeners ends the LISTEN connections of the run until the watch of each store ended a session.
func (p *postgresBackend) terminateListeners(ctx context.Context, testRun *run) (string, error) {
	before := testRun.storeSessions()
	terminated := 0

	for attempt := 1; attempt <= killAttempts; attempt++ {
		count, err := p.server.Terminate(ctx, listenConnections, runApplication)
		if err != nil {
			return "", fmt.Errorf("failed to terminate the LISTEN connections: %w", err)
		}

		terminated += count

		if testRun.resumed(ctx, before) {
			return fmt.Sprintf("%d connections in %d attempts, and the watch of each store resumed", terminated, attempt), nil
		}
	}

	resumeErr := fmt.Errorf("a watch of a store did not resume in %d attempts", killAttempts)

	return fmt.Sprintf("%d connections", terminated), resumeErr
}

// terminateTransactions ends the connections of the run in a transaction, until it ended one.
func (p *postgresBackend) terminateTransactions(ctx context.Context, _ *run) (string, error) {
	for attempt := 1; attempt <= killAttempts; attempt++ {
		terminated, err := p.server.Terminate(ctx, transactionConnections, runApplication)
		if err != nil {
			return "", fmt.Errorf("failed to terminate the connections in a transaction: %w", err)
		}

		if terminated > 0 {
			return fmt.Sprintf("%d connections in %d attempts", terminated, attempt), nil
		}

		sleep(ctx, retryDelay)
	}

	return "", errors.New("no connection of the run was in a transaction")
}

// pause freezes the container for serverPause: each watch pings its frozen LISTEN connection, and ends.
func (p *postgresBackend) pause(ctx context.Context, _ *run) (string, error) {
	if err := p.server.Pause(ctx); err != nil {
		return "", fmt.Errorf("failed to pause the server: %w", err)
	}

	sleep(ctx, serverPause)

	if err := p.server.Unpause(context.WithoutCancel(ctx)); err != nil {
		return "", fmt.Errorf("failed to unpause the server: %w", err)
	}

	return fmt.Sprintf("for %v", serverPause), nil
}

// abandonCounter increments the counter of the revisions in a transaction that a frozen process leaves.
func (p *postgresBackend) abandonCounter(ctx context.Context, _ *run) (string, error) {
	increment := "UPDATE " + pq.QuoteIdentifier(p.schema) + "." + pq.QuoteIdentifier(counterTable) +
		" SET revision = revision + 1"

	held, err := p.server.AbandonTransaction(ctx, increment, timeout())
	if err != nil {
		return "", fmt.Errorf("failed to abandon a transaction: %w", err)
	}

	return fmt.Sprintf("the counter was held for %v", held.Round(time.Millisecond)), nil
}
