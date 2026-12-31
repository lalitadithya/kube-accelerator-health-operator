package postgresqltest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	"k8s.io/apimachinery/pkg/util/uuid"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// errPortTaken tells that another server answers at the port of the host network of a restartable container.
var errPortTaken = fmt.Errorf("another server answers at the port of the container: %w", sharederrors.ErrConflict)

// Server is the PostgreSQL server of a container of the tests.
type Server struct {
	// URI is the connection string of the user postgres, with its password and with no TLS parameter.
	URI string

	// SSLMode is the sslmode of a client of the server: disable with no TLS, verify-full with TLS.
	SSLMode string

	// container is the name of the container.
	container string

	// tlsDir is the folder of the TLS files of the container, or empty for no TLS.
	tlsDir string

	// tlsAuth is the authentication of a container with TLS.
	tlsAuth string

	// restartable tells that the container keeps its data on a volume, and serves on a port of the host network.
	restartable bool

	// runID names the run in the name of the container, the prefix of the schemas and the cluster_name of the server.
	runID string

	// connector opens the connections of the admin client.
	connector *pq.Connector

	// admin is a client of the server, for the commands of the tests.
	admin *sql.DB

	// prefix starts the names of the schemas of NewSchema.
	prefix string

	// schemas counts the schemas of NewSchema.
	schemas atomic.Int64
}

// Start starts a new container of Image with Label, and waits until its server answers.
func Start(ctx context.Context, opts Options) (*Server, error) {
	if _, err := exec.LookPath(sharedtypes.DockerCLI); err != nil {
		return nil, fmt.Errorf("failed to find docker to run the image %s: %w", Image, err)
	}

	if opts.Restartable && opts.TLSDir != "" {
		return nil, fmt.Errorf("a restartable container has no TLS: %w", sharederrors.ErrInvalid)
	}

	var errs []error

	for range startAttempts {
		server, err := start(ctx, opts)
		if err != nil {
			errs = append(errs, err)

			if !errors.Is(err, sharederrors.ErrConflict) {
				break
			}

			continue
		}

		return server, nil
	}

	return nil, fmt.Errorf("failed to start PostgreSQL in %d attempts: %w", len(errs), errors.Join(errs...))
}

// start is one attempt of Start.
func start(ctx context.Context, opts Options) (*Server, error) {
	runID := string(uuid.NewUUID())[:8]
	server := &Server{
		container:   "kube-accelerator-health-operator-postgresql-" + runID,
		tlsDir:      opts.TLSDir,
		tlsAuth:     cmp.Or(opts.TLSAuth, AuthCertificate),
		restartable: opts.Restartable,
		runID:       runID,
		prefix:      "test_" + runID + "_",
	}

	if err := server.run(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("failed to start the container %s: %w", server.container, err), server.Stop())
	}

	return server, nil
}

// run starts the container, connects the admin client, and checks that the server of the address is the container.
func (s *Server) run(ctx context.Context) error {
	password, err := newPassword()
	if err != nil {
		return fmt.Errorf("failed to make the password of the user %s: %w", User, err)
	}

	address, err := s.runContainer(ctx, password)
	if err != nil {
		return err
	}

	s.URI = s.clientURI(address, password)

	s.SSLMode = sharedtypes.PostgreSQLSSLModeDisable
	if s.tlsDir != "" {
		s.SSLMode = sslModeVerifyFull
	}

	if err := s.connect(ctx, s.adminURI(address, password)); err != nil {
		return fmt.Errorf("failed to connect to the container: %w", err)
	}

	var clusterName string

	if err := s.admin.QueryRowContext(ctx, "SELECT current_setting('cluster_name')").Scan(&clusterName); err != nil {
		return fmt.Errorf("failed to read the cluster name of the server: %w", err)
	}

	if clusterName != s.runID {
		return errPortTaken
	}

	return nil
}

// runContainer runs the container, and returns the address of its server: on the host network, or a published port.
func (s *Server) runContainer(ctx context.Context, password string) (string, error) {
	if s.restartable {
		port, err := freePort(ctx)
		if err != nil {
			return "", fmt.Errorf("failed to find a port: %w", err)
		}

		if _, err := docker(ctx, s.runArgs(password, port)...); err != nil {
			return "", fmt.Errorf("failed to run the image %s: %w", Image, err)
		}

		return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), nil
	}

	if _, err := docker(ctx, s.runArgs(password, 0)...); err != nil {
		return "", fmt.Errorf("failed to run the image %s: %w", Image, err)
	}

	addresses, err := docker(ctx, "port", s.container, containerPort)
	if err != nil {
		return "", fmt.Errorf("failed to read the port of the container: %w", err)
	}

	address, _, _ := strings.Cut(strings.TrimSpace(addresses), "\n")
	if _, _, err := net.SplitHostPort(address); err != nil {
		return "", fmt.Errorf("failed to parse the port %q of the container: %w", addresses, err)
	}

	return address, nil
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

// runArgs returns the arguments of docker run: the host network for a restartable container, tlsScript for TLS.
func (s *Server) runArgs(password string, port int) []string {
	args := []string{
		"run",
		"-d",
		"--name",
		s.container,
		"--label",
		Label,
		"-e",
		"POSTGRES_PASSWORD=" + password,
	}
	serverArgs := []string{
		"postgres",
		"-c",
		"max_connections=" + maxConnections,
		"-c",
		"cluster_name=" + s.runID,
	}

	if s.restartable {
		hostArgs := []string{
			"--network",
			"host",
			"-v",
			dataFolder,
			"-e",
			"PGPORT=" + strconv.Itoa(port),
			Image,
		}

		args = append(args, hostArgs...)
		args = append(args, serverArgs...)

		return append(args, "-c", "listen_addresses=127.0.0.1")
	}

	args = append(args, "--rm", "--tmpfs", dataFolder, "-p", "127.0.0.1::"+containerPort)

	if s.tlsDir == "" {
		args = append(args, Image)

		return append(args, serverArgs...)
	}

	tlsArgs := []string{
		"-c",
		"ssl=on",
		"-c",
		"ssl_ca_file=" + tlsFolder + "/" + sharedtypes.ContainerTLSCAFile,
		"-c",
		"ssl_cert_file=" + tlsFolder + "/" + sharedtypes.ContainerTLSCertFile,
		"-c",
		"ssl_key_file=" + tlsFolder + "/" + sharedtypes.ContainerTLSKeyFile,
		"-c",
		"hba_file=" + tlsFolder + "/pg_hba.conf",
	}

	args = append(
		args,
		"-v",
		s.tlsDir+":"+sharedtypes.ContainerTLSMount+":ro",
		"--entrypoint",
		"bash",
		Image,
		"-c",
		s.tlsScript(),
		"start",
	)
	args = append(args, serverArgs...)

	return append(args, tlsArgs...)
}

// tlsScript returns the start script of a container with TLS, which accepts only TLS connections with tlsAuth.
func (s *Server) tlsScript() string {
	serverFiles := []string{
		sharedtypes.ContainerTLSMount + "/" + sharedtypes.ContainerTLSCAFile,
		sharedtypes.ContainerTLSMount + "/" + sharedtypes.ContainerTLSCertFile,
		sharedtypes.ContainerTLSMount + "/" + sharedtypes.ContainerTLSKeyFile,
	}
	lines := []string{
		"set -e",
		"install -d -o postgres -g postgres -m 0700 " + tlsFolder,
		"install -o postgres -g postgres -m 0600 " + strings.Join(serverFiles, " ") + " " + tlsFolder,
		"printf '" + tlsHBA + s.tlsAuth + `\n' > ` + tlsFolder + "/pg_hba.conf",
		"chown postgres:postgres " + tlsFolder + "/pg_hba.conf",
		`exec docker-entrypoint.sh "$@"`,
	}

	return strings.Join(lines, "\n")
}

// clientURI returns the connection string of the user postgres at address, with its password.
func (s *Server) clientURI(address, password string) string {
	uri := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(User, password),
		Host:   address,
		Path:   "/" + Database,
	}

	return uri.String()
}

// adminURI returns the connection string of the admin client: the client URI, with its TLS and connect_timeout.
func (s *Server) adminURI(address, password string) string {
	query := url.Values{
		"sslmode":         {sharedtypes.PostgreSQLSSLModeDisable},
		"connect_timeout": {connectTimeout},
	}
	if s.tlsDir != "" {
		query.Set("sslmode", sslModeVerifyFull)
		query.Set("sslrootcert", filepath.Join(s.tlsDir, sharedtypes.ContainerTLSCAFile))
		query.Set("sslcert", filepath.Join(s.tlsDir, TLSClientCertFile))
		query.Set("sslkey", filepath.Join(s.tlsDir, TLSClientKeyFile))
	}

	return s.clientURI(address, password) + "?" + query.Encode()
}

// newPassword returns a new random password of the user postgres.
func newPassword() (string, error) {
	secret := make([]byte, 16)
	if _, err := rand.Read(secret); err != nil {
		return "", fmt.Errorf("failed to read random bytes: %w", err)
	}

	return hex.EncodeToString(secret), nil
}

// docker runs the docker CLI with args, and returns its output.
func docker(ctx context.Context, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer

	//nolint:gosec // The command is the constant sharedtypes.DockerCLI, and the arguments come from the test helper.
	cmd := exec.CommandContext(ctx, sharedtypes.DockerCLI, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errorOutput := strings.TrimSpace(stderr.String())

		return "", fmt.Errorf("failed to run docker %s (stderr %q): %w", args[0], errorOutput, err)
	}

	return stdout.String(), nil
}

// connect opens the admin client of uri, and waits until the server answers.
func (s *Server) connect(ctx context.Context, uri string) error {
	connector, err := pq.NewConnector(uri)
	if err != nil {
		return fmt.Errorf("failed to read the connection string of the admin client: %w", err)
	}

	s.connector = connector
	s.admin = sql.OpenDB(connector)

	ctx, cancel := context.WithTimeout(ctx, sharedtypes.ContainerStartTimeout)
	defer cancel()

	answers := func() bool {
		return s.admin.PingContext(ctx) == nil
	}

	if err := poll(ctx, answers); err != nil {
		return fmt.Errorf("failed to wait for an answer of PostgreSQL: %w", err)
	}

	return nil
}

// poll calls done at each sharedtypes.ContainerPollInterval until it reports true, or until ctx ends.
func poll(ctx context.Context, done func() bool) error {
	ticker := time.NewTicker(sharedtypes.ContainerPollInterval)
	defer ticker.Stop()

	for !done() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to wait for the condition: %w", ctx.Err())
		case <-ticker.C:
		}
	}

	return nil
}

// Stop closes the admin client, and removes the container with its data.
func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), sharedtypes.ContainerStopTimeout)
	defer cancel()

	var errs []error

	if s.admin != nil {
		if err := s.admin.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close the admin client: %w", err))
		}
	}

	if _, err := docker(ctx, "rm", "--force", "--volumes", s.container); err != nil {
		errs = append(errs, fmt.Errorf("failed to remove the container %s: %w", s.container, err))
	}

	return errors.Join(errs...)
}

// Container returns the name of the container.
func (s *Server) Container() string {
	return s.container
}

// NewSchema returns the name of a new schema for a spec, with the prefix of the run.
func (s *Server) NewSchema() string {
	return s.prefix + strconv.FormatInt(s.schemas.Add(1), 10)
}

// Admin returns the client of the user postgres, for the commands of the tests.
func (s *Server) Admin() *sql.DB {
	return s.admin
}
