package postgresqltest

import (
	"time"
)

// pingTimeout is the longest wait for one answer of the server in WaitHealthy.
const pingTimeout = 2 * time.Second

// terminateBackends ends the server processes of the client connections that a condition selects, and counts them.
const terminateBackends = `SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity
	WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND `

// proxyBuffer is the size of the buffer of one direction of a link of a Proxy.
const proxyBuffer = 32 * 1024

const (
	// Image is the image of the containers. Change it together with the image of test/postgresql/postgresql.yaml.
	//
	//renovate:datasource=docker depName=docker.io/library/postgres
	Image = "docker.io/library/postgres:18.7@sha256:6ffe8a1f493d046f17c6ba72238347d9b9c63bf90d1dd385ecee394942eaf8bc"

	// Label marks the containers of the tests. "make postgresql-test-clean" removes the containers with it.
	Label = "kube-accelerator-health-operator.test=postgresql"

	// User is the superuser of the container.
	User = "postgres"

	// Database is the database of the container. It holds the schemas of the specs.
	Database = "postgres"
)

const (
	// startAttempts is the number of the attempts of Start: an attempt fails with errPortTaken on a taken port.
	startAttempts = 3

	// connectTimeout is connect_timeout of the admin client, in seconds: a frozen server holds no connect for longer.
	connectTimeout = "10"

	// maxConnections is max_connections of the server: the specs open many clients and LISTEN connections.
	maxConnections = "300"

	// dataFolder is the data folder of the image, on tmpfs in the container.
	dataFolder = "/var/lib/postgresql"

	// containerPort is the port of PostgreSQL in the container.
	containerPort = "5432/tcp"

	// sslModeVerifyFull is the sslmode of a client of a container with TLS.
	sslModeVerifyFull = "verify-full"
)

// The files of Options.TLSDir.
const (
	// TLSClientCertFile is the client certificate of the user postgres, for the admin client.
	TLSClientCertFile = "client.crt"

	// TLSClientKeyFile is the key of the client certificate of the user postgres, with the mode 0600.
	TLSClientKeyFile = "client.key"
)

// tlsFolder holds the copies of the TLS files that the user postgres owns in a container with TLS, and pg_hba.conf.
const tlsFolder = "/etc/postgresql-tls"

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
