package postgresqltest

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"time"
)

// pingTimeout is the longest wait for one answer of the server in WaitHealthy.
const pingTimeout = 2 * time.Second

// terminateBackends ends the server processes of the client connections that a condition selects, and counts them.
const terminateBackends = `SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity
	WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND `

// Restart kills the container, and starts it again with its data, as after a crash of the server.
func (s *Server) Restart(ctx context.Context) error {
	if _, err := docker(ctx, "restart", "--time", "0", s.container); err != nil {
		return fmt.Errorf("failed to restart the container %s: %w", s.container, err)
	}

	return nil
}

// Pause freezes the processes of the container: the server answers no command until Unpause.
func (s *Server) Pause(ctx context.Context) error {
	if _, err := docker(ctx, "pause", s.container); err != nil {
		return fmt.Errorf("failed to pause the container %s: %w", s.container, err)
	}

	return nil
}

// Unpause lets the processes of the container run again.
func (s *Server) Unpause(ctx context.Context) error {
	if _, err := docker(ctx, "unpause", s.container); err != nil {
		return fmt.Errorf("failed to unpause the container %s: %w", s.container, err)
	}

	return nil
}

// WaitHealthy waits until the server answers again, or until ctx ends.
func (s *Server) WaitHealthy(ctx context.Context) error {
	answers := func() bool {
		pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		defer cancel()

		return s.admin.PingContext(pingCtx) == nil
	}

	if err := poll(ctx, answers); err != nil {
		return fmt.Errorf("failed to wait for an answer of PostgreSQL: %w", err)
	}

	return nil
}

// Terminate ends the server processes of the client connections that the SQL condition selects, and counts them.
func (s *Server) Terminate(ctx context.Context, condition string, args ...any) (int, error) {
	var terminated int

	err := s.admin.
		QueryRowContext(ctx, terminateBackends+"("+condition+")", args...).
		Scan(&terminated)
	if err != nil {
		return 0, fmt.Errorf("failed to terminate the connections: %w", err)
	}

	return terminated, nil
}

// AbandonTransaction runs statement in a transaction that no client ends, and returns the wait for its end.
func (s *Server) AbandonTransaction(
	ctx context.Context,
	statement string,
	idleTimeout time.Duration,
) (time.Duration, error) {
	abandoned := sql.OpenDB(s.connector)
	defer abandoned.Close()

	conn, err := abandoned.Conn(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to open the connection of the transaction: %w", err)
	}
	defer conn.Close()

	var pid int

	if err := conn.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		return 0, fmt.Errorf("failed to read the process of the connection: %w", err)
	}

	setTimeout := "SELECT set_config('idle_in_transaction_session_timeout', $1, false)"
	if _, err := conn.ExecContext(ctx, setTimeout, strconv.FormatInt(idleTimeout.Milliseconds(), 10)); err != nil {
		return 0, fmt.Errorf("failed to set the timeout of an idle transaction: %w", err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin the transaction: %w", err)
	}

	if _, err := tx.ExecContext(ctx, statement); err != nil {
		return 0, fmt.Errorf("failed to run the statement of the transaction: %w", err)
	}

	held := time.Now()

	waitCtx, cancel := context.WithTimeout(ctx, idleTimeout+startTimeout)
	defer cancel()

	ended := func() bool {
		var alive bool

		err := s.admin.
			QueryRowContext(waitCtx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)", pid).
			Scan(&alive)

		return err == nil && !alive
	}

	if err := poll(waitCtx, ended); err != nil {
		return 0, fmt.Errorf("failed to wait for the end of the abandoned transaction: %w", err)
	}

	waited := time.Since(held)

	_ = tx.Rollback()

	return waited, nil
}
