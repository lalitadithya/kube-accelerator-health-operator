package postgresqltest

import (
	"context"
	"fmt"
)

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
