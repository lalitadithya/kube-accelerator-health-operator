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
)

const (
	// Image is the image of the containers. Change it together with the image of test/postgresql/postgresql.yaml.
	Image = "docker.io/library/postgres:18.7"

	// Label marks the containers of the tests. "make postgresql-test-clean" removes the containers with it.
	Label = "kube-accelerator-health-operator.test=postgresql"

	// User is the superuser of the container.
	User = "postgres"

	// Database is the database of the container. It holds the schemas of the specs.
	Database = "postgres"
)

const (
	// startTimeout is the longest wait for the server of a new container.
	startTimeout = time.Minute

	// stopTimeout is the longest wait for the removal of the container.
	stopTimeout = time.Minute

	// startAttempts is the number of the attempts of Start: an attempt fails with errPortTaken on a taken port.
	startAttempts = 3

	// connectTimeout is connect_timeout of the admin client, in seconds: a frozen server holds no connect for longer.
	connectTimeout = "10"

	// pollInterval is the time between two checks of a wait.
	pollInterval = 100 * time.Millisecond

	// maxConnections is max_connections of the server: the specs open many clients and LISTEN connections.
	maxConnections = "300"

	// dataFolder is the data folder of the image, on tmpfs in the container.
	dataFolder = "/var/lib/postgresql"

	// containerPort is the port of PostgreSQL in the container.
	containerPort = "5432/tcp"

	// dockerCLI is the name of the docker CLI in the PATH.
	dockerCLI = "docker"

	// sslModeDisable is the sslmode of a client of a container with no TLS.
	sslModeDisable = "disable"

	// sslModeVerifyFull is the sslmode of a client of a container with TLS.
	sslModeVerifyFull = "verify-full"
)

// The files of Options.TLSDir.
const (
	// TLSCAFile is the CA certificate of the server and of the clients.
	TLSCAFile = "ca.crt"

	// TLSServerCertFile is the certificate of the server.
	TLSServerCertFile = "server.crt"

	// TLSServerKeyFile is the key of the certificate of the server.
	TLSServerKeyFile = "server.key"

	// TLSClientCertFile is the client certificate of the user postgres, for the admin client.
	TLSClientCertFile = "client.crt"

	// TLSClientKeyFile is the key of the client certificate of the user postgres, with the mode 0600.
	TLSClientKeyFile = "client.key"
)

// The folders of the TLS files in a container with TLS.
const (
	// tlsMount is the folder of Options.TLSDir in the container.
	tlsMount = "/tls"

	// tlsFolder holds the copies of the TLS files that the user postgres owns, and the file pg_hba.conf.
	tlsFolder = "/etc/postgresql-tls"
)

// errPortTaken tells that another server answers at the port of the host network of a restartable container.
var errPortTaken = errors.New("another server answers at the port of the container")

// tlsHBA is the start of the pg_hba.conf of a container with TLS, for printf: trust on the socket, and TLS only.
const tlsHBA = `local all all trust\nhostssl all all all ` //nolint:dupword // the fields of pg_hba.conf

// The authentications of the TLS connections of a container with TLS: the method of its line hostssl of pg_hba.conf.
const (
	// AuthCertificate is the client certificate, whose common name is the name of the user.
	AuthCertificate = "cert"

	// AuthSCRAM is the password, with SCRAM.
	AuthSCRAM = "scram-sha-256"

	// AuthSCRAMAndCertificate is the password with SCRAM, and a client certificate of the user.
	AuthSCRAMAndCertificate = "scram-sha-256 clientcert=verify-full"
)

// Options select the container of the tests.
type Options struct {
	// TLSDir holds the TLS files of the server and of the admin client for a container that needs TLS, or is empty.
	TLSDir string

	// TLSAuth is the authentication of a container with TLS: AuthCertificate, the default, or another Auth constant.
	TLSAuth string

	// Restartable keeps the data on a volume and the address on the host network, so that a restart keeps both.
	Restartable bool
}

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
	if _, err := exec.LookPath(dockerCLI); err != nil {
		return nil, fmt.Errorf("failed to find docker to run the image %s: %w", Image, err)
	}

	if opts.Restartable && opts.TLSDir != "" {
		return nil, errors.New("a restartable container has no TLS")
	}

	var errs []error

	for range startAttempts {
		server, err := start(ctx, opts)
		if err == nil {
			return server, nil
		}

		errs = append(errs, err)

		if !errors.Is(err, errPortTaken) {
			break
		}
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

	s.SSLMode = sslModeDisable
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
		"ssl_ca_file=" + tlsFolder + "/" + TLSCAFile,
		"-c",
		"ssl_cert_file=" + tlsFolder + "/" + TLSServerCertFile,
		"-c",
		"ssl_key_file=" + tlsFolder + "/" + TLSServerKeyFile,
		"-c",
		"hba_file=" + tlsFolder + "/pg_hba.conf",
	}

	args = append(args, "-v", s.tlsDir+":"+tlsMount+":ro", "--entrypoint", "bash", Image, "-c", s.tlsScript(), "start")
	args = append(args, serverArgs...)

	return append(args, tlsArgs...)
}

// tlsScript returns the start script of a container with TLS, which accepts only TLS connections with tlsAuth.
func (s *Server) tlsScript() string {
	serverFiles := []string{
		tlsMount + "/" + TLSCAFile,
		tlsMount + "/" + TLSServerCertFile,
		tlsMount + "/" + TLSServerKeyFile,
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
		"sslmode":         {sslModeDisable},
		"connect_timeout": {connectTimeout},
	}
	if s.tlsDir != "" {
		query.Set("sslmode", sslModeVerifyFull)
		query.Set("sslrootcert", filepath.Join(s.tlsDir, TLSCAFile))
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

	cmd := exec.CommandContext(ctx, dockerCLI, args...)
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

	ctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()

	answers := func() bool {
		return s.admin.PingContext(ctx) == nil
	}

	if err := poll(ctx, answers); err != nil {
		return fmt.Errorf("failed to wait for an answer of PostgreSQL: %w", err)
	}

	return nil
}

// poll calls done at each pollInterval until it reports true, or until ctx ends.
func poll(ctx context.Context, done func() bool) error {
	ticker := time.NewTicker(pollInterval)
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
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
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
