package valkeytest

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/valkey-io/valkey-go"
	"k8s.io/apimachinery/pkg/util/uuid"
)

const (
	// Image is the image of the containers.
	Image = "docker.io/valkey/valkey:9.0.9"

	// Label marks the containers of the tests.
	Label = "kube-accelerator-health-operator.test=valkey"
)

// The files of Options.TLSDir, which the user of the server in the container can read.
const (
	// TLSCAFile is the CA certificate of the server.
	TLSCAFile = "ca.crt"

	// TLSCertFile is the certificate of the server, for 127.0.0.1.
	TLSCertFile = "server.crt"

	// TLSKeyFile is the key of the certificate of the server.
	TLSKeyFile = "server.key"
)

const (
	// containerPort is the port of Valkey in the container.
	containerPort = "6379"

	// tlsMount is the folder of Options.TLSDir in the container.
	tlsMount = "/tls"

	// startTimeout is the longest wait for an answer of the server.
	startTimeout = time.Minute

	// stopTimeout is the longest wait for the end of the server or of the container.
	stopTimeout = time.Minute

	// pollInterval is the time between two checks of a wait.
	pollInterval = 100 * time.Millisecond

	// dockerCLI is the name of the docker CLI in the PATH.
	dockerCLI = "docker"
)

// Options select the Valkey of a Server.
type Options struct {
	// TLSDir holds TLSCAFile, TLSCertFile and TLSKeyFile for a server of TLS only, or is empty for no TLS.
	TLSDir string
}

// Server is a Valkey server in a container.
type Server struct {
	// Address is the host and the port of the server: 127.0.0.1 and a free port.
	Address string

	// Password is the password of the default user of the server.
	Password string

	// container is the name of the container.
	container string

	// client is a client of the server, for the commands of the tests.
	client valkey.Client
}

// Start starts a container of Image with Label and a new password, and waits until the server answers.
func Start(ctx context.Context, opts Options) (*Server, error) {
	if _, err := exec.LookPath(dockerCLI); err != nil {
		return nil, fmt.Errorf("failed to find docker to run the image %s: %w", Image, err)
	}

	port, err := freePort(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to find a port for Valkey: %w", err)
	}

	server := &Server{
		Address:   net.JoinHostPort("127.0.0.1", strconv.Itoa(port)),
		Password:  rand.Text(),
		container: "kube-accelerator-health-operator-valkey-" + string(uuid.NewUUID())[:8],
	}

	tlsConfig, err := clientTLS(opts.TLSDir)
	if err != nil {
		return nil, fmt.Errorf("failed to read the CA of the server: %w", err)
	}

	if _, err := docker(ctx, runArgs(server, opts)...); err != nil {
		return nil, fmt.Errorf("failed to run the image %s: %w", Image, err)
	}

	server.client, err = valkey.NewClient(valkey.ClientOption{
		InitAddress:       []string{server.Address},
		Password:          server.Password,
		TLSConfig:         tlsConfig,
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if server.client == nil {
		return nil, errors.Join(fmt.Errorf("failed to create the client of the tests: %w", err), server.Stop())
	}

	if err := server.waitAnswer(ctx); err != nil {
		return nil, errors.Join(err, server.Stop())
	}

	return server, nil
}

// runArgs returns the arguments of docker run for the container of server: no persistence, the password, and TLS.
func runArgs(server *Server, opts Options) []string {
	args := []string{
		"run",
		"-d",
		"--name",
		server.container,
		"--label",
		Label,
		"-p",
		server.Address + ":" + containerPort,
	}

	serverArgs := []string{
		"valkey-server",
		"--save",
		"",
		"--appendonly",
		"no",
		"--requirepass",
		server.Password,
	}

	if opts.TLSDir == "" {
		return append(append(args, Image), serverArgs...)
	}

	args = append(args, "-v", opts.TLSDir+":"+tlsMount+":ro")
	serverArgs = append(
		serverArgs,
		"--port",
		"0",
		"--tls-port",
		containerPort,
		"--tls-cert-file",
		tlsMount+"/"+TLSCertFile,
		"--tls-key-file",
		tlsMount+"/"+TLSKeyFile,
		"--tls-ca-cert-file",
		tlsMount+"/"+TLSCAFile,
		"--tls-auth-clients",
		"no",
	)

	return append(append(args, Image), serverArgs...)
}

// clientTLS returns the TLS configuration that trusts the CA of dir, or nil for no folder.
func clientTLS(dir string) (*tls.Config, error) {
	if dir == "" {
		return nil, nil
	}

	data, err := os.ReadFile(filepath.Join(dir, TLSCAFile))
	if err != nil {
		return nil, fmt.Errorf("failed to read the CA certificate: %w", err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("the file %s has no PEM certificate", TLSCAFile)
	}

	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
	}

	return config, nil
}

// freePort returns a TCP port of 127.0.0.1 that no process uses now.
func freePort(ctx context.Context) (int, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("failed to listen on a free port: %w", err)
	}

	port := listener.Addr().(*net.TCPAddr).Port

	if err := listener.Close(); err != nil {
		return 0, fmt.Errorf("failed to close the listener on the port %d: %w", port, err)
	}

	return port, nil
}

// docker runs the docker CLI with args, and returns its output.
func docker(ctx context.Context, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer

	cmd := exec.CommandContext(ctx, dockerCLI, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errorOutput := strings.TrimSpace(stderr.String())

		return "", fmt.Errorf("failed to run docker %s (stderr %q): %w", args[0], errorOutput, err)
	}

	return stdout.String(), nil
}

// waitAnswer pings the server until it answers, or until startTimeout ends.
func (s *Server) waitAnswer(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		err := s.client.Do(ctx, s.client.B().Ping().Build()).Error()
		if err == nil {
			return nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to wait for an answer of Valkey: %w", errors.Join(err, ctx.Err()))
		case <-ticker.C:
		}
	}
}

// Client returns the client of the server, for the commands of the tests.
func (s *Server) Client() valkey.Client {
	return s.client
}

// Down stops the server in its container: the address then refuses each connection.
func (s *Server) Down(ctx context.Context) error {
	if _, err := docker(ctx, "stop", s.container); err != nil {
		return fmt.Errorf("failed to stop the container %s: %w", s.container, err)
	}

	return nil
}

// Up starts the server again in its container, with no data, and waits until it answers.
func (s *Server) Up(ctx context.Context) error {
	if _, err := docker(ctx, "start", s.container); err != nil {
		return fmt.Errorf("failed to start the container %s: %w", s.container, err)
	}

	return s.waitAnswer(ctx)
}

// Pause freezes the server: it answers no command until Unpause.
func (s *Server) Pause(ctx context.Context) error {
	if _, err := docker(ctx, "pause", s.container); err != nil {
		return fmt.Errorf("failed to pause the container %s: %w", s.container, err)
	}

	return nil
}

// Unpause lets the server run again.
func (s *Server) Unpause(ctx context.Context) error {
	if _, err := docker(ctx, "unpause", s.container); err != nil {
		return fmt.Errorf("failed to unpause the container %s: %w", s.container, err)
	}

	return nil
}

// Stop closes the client of the tests, and removes the container.
func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()

	if s.client != nil {
		s.client.Close()
	}

	if _, err := docker(ctx, "rm", "--force", s.container); err != nil {
		return fmt.Errorf("failed to remove the container %s: %w", s.container, err)
	}

	return nil
}
