package postgresql

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql/postgresqltest"
)

// The files of the client certificate of the apiserver, beside the files of postgresqltest.Options.TLSDir.
const (
	// clientCertFile is the client certificate of the apiserver.
	clientCertFile = "apiserver.crt"

	// clientKeyFile is the key of the client certificate of the apiserver.
	clientKeyFile = "apiserver.key"
)

// The user of the apiserver in the specs of the authentications.
const (
	// apiserverUser is the user of the apiserver: the common name of its client certificate.
	apiserverUser = "apiserver"

	// schemaOwner owns a schema, and has no right on the database.
	schemaOwner = "schema_owner"

	// userPassword is the password of the users of the specs.
	userPassword = "user-password"

	// wrongPassword is not the password of a user.
	wrongPassword = "wrong-password"
)

// noTLS names the server of the suite in the specs of the authentications: it has no TLS, and it needs the password.
const noTLS = "no-tls"

// tlsTimeout is the timeout of a client of the TLS specs.
const tlsTimeout = 5 * time.Second

// issuer is a CA that signs the certificates of the TLS specs.
type issuer struct {
	// certificate is the certificate of the CA.
	certificate *x509.Certificate

	// key is the key of the CA.
	key *ecdsa.PrivateKey
}

// newIssuer returns a new CA, and writes its certificate to the file postgresqltest.TLSCAFile of dir.
func newIssuer(dir string) *issuer {
	GinkgoHelper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	Expect(err).NotTo(HaveOccurred())

	certificate, err := x509.ParseCertificate(der)
	Expect(err).NotTo(HaveOccurred())

	writePEM(filepath.Join(dir, postgresqltest.TLSCAFile), pemBlock("CERTIFICATE", der))

	return &issuer{certificate: certificate, key: key}
}

// issue writes a certificate of the common name for 127.0.0.1 that the CA signs, and its key with the mode 0600.
func (c *issuer) issue(certFile, keyFile string, serial int64, commonName string, usages ...x509.ExtKeyUsage) {
	GinkgoHelper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())

	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, c.certificate, &key.PublicKey, c.key)
	Expect(err).NotTo(HaveOccurred())

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	Expect(err).NotTo(HaveOccurred())

	writePEM(certFile, pemBlock("CERTIFICATE", der))
	writePEM(keyFile, pemBlock("PRIVATE KEY", keyDER))
	Expect(os.Chmod(keyFile, 0o600)).To(Succeed())
}

// pemBlock returns der as a PEM block of the type.
func pemBlock(blockType string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
}

// writePEM writes a PEM block to file, which the root user of the container can read.
func writePEM(file string, block []byte) {
	GinkgoHelper()

	Expect(os.WriteFile(file, block, 0o644)).To(Succeed())
}

// createUser creates the user apiserver with its password on target, with the right to create schemas.
func createUser(ctx context.Context, target *postgresqltest.Server) {
	GinkgoHelper()

	statements := []string{
		"CREATE ROLE " + pq.QuoteIdentifier(apiserverUser) + " LOGIN PASSWORD " + pq.QuoteLiteral(userPassword),
		"GRANT CREATE ON DATABASE " + pq.QuoteIdentifier(postgresqltest.Database) +
			" TO " + pq.QuoteIdentifier(apiserverUser),
	}

	for _, statement := range statements {
		_, err := target.Admin().ExecContext(ctx, statement)
		Expect(err).NotTo(HaveOccurred())
	}
}

// userURI returns the connection string of the user to target, with password unless it is empty.
func userURI(target *postgresqltest.Server, user, password string) string {
	GinkgoHelper()

	uri, err := url.Parse(target.URI)
	Expect(err).NotTo(HaveOccurred())

	uri.User = url.UserPassword(user, password)
	if password == "" {
		uri.User = url.User(user)
	}

	return uri.String()
}

// inDir returns options with its TLS files in dir.
func inDir(dir string, options ConnectOptions) ConnectOptions {
	for _, file := range []*string{&options.CAFile, &options.CertFile, &options.KeyFile} {
		if *file != "" {
			*file = filepath.Join(dir, *file)
		}
	}

	return options
}

var _ = Describe("A client of a server that needs an authentication", Ordered, func() {
	var (
		dir     string
		servers map[string]*postgresqltest.Server
	)

	BeforeAll(func(ctx SpecContext) {
		dir = GinkgoT().TempDir()
		Expect(os.Chmod(dir, 0o755)).To(Succeed())

		ca := newIssuer(dir)
		ca.issue(
			filepath.Join(dir, postgresqltest.TLSServerCertFile),
			filepath.Join(dir, postgresqltest.TLSServerKeyFile),
			2,
			"postgresql",
			x509.ExtKeyUsageServerAuth,
		)
		ca.issue(
			filepath.Join(dir, postgresqltest.TLSClientCertFile),
			filepath.Join(dir, postgresqltest.TLSClientKeyFile),
			3,
			postgresqltest.User,
			x509.ExtKeyUsageClientAuth,
		)
		ca.issue(
			filepath.Join(dir, clientCertFile),
			filepath.Join(dir, clientKeyFile),
			4,
			apiserverUser,
			x509.ExtKeyUsageClientAuth,
		)

		servers = map[string]*postgresqltest.Server{noTLS: server}

		tlsAuths := []string{
			postgresqltest.AuthCertificate,
			postgresqltest.AuthSCRAM,
			postgresqltest.AuthSCRAMAndCertificate,
		}

		for _, tlsAuth := range tlsAuths {
			tlsServer, err := postgresqltest.Start(ctx, postgresqltest.Options{TLSDir: dir, TLSAuth: tlsAuth})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(tlsServer.Stop)

			servers[tlsAuth] = tlsServer
		}

		for _, target := range servers {
			createUser(ctx, target)
		}
	})

	DescribeTable("connects with the sslmode and the authentication that the server accepts, and watches",
		func(ctx SpecContext, serverName, password string, options ConnectOptions, encrypted bool) {
			uri := userURI(servers[serverName], apiserverUser, password)
			authClient, err := Connect(ctx, uri, withLimits(inDir(dir, options), tlsTimeout))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(authClient.Close()).To(Succeed()) })

			var (
				user string
				ssl  bool
			)

			err = authClient.db.
				QueryRowContext(ctx, "SELECT current_user, ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()").
				Scan(&user, &ssl)
			Expect(err).NotTo(HaveOccurred())
			Expect(user).To(Equal(apiserverUser))
			Expect(ssl).To(Equal(encrypted))

			store, _ := newStore(ctx, authClient, server.NewSchema())
			watcher := watchFrom(ctx, store, createPod(ctx, store, "a"))
			createPod(ctx, store, "b")
			Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", "b"))
		},
		Entry("disable, with the password, to a server with no TLS",
			noTLS,
			userPassword,
			ConnectOptions{SSLMode: "disable"},
			false,
		),
		Entry("allow, which tries no TLS first, to a server with no TLS",
			noTLS,
			userPassword,
			ConnectOptions{SSLMode: "allow"},
			false,
		),
		Entry("prefer, which falls back to no TLS, to a server with no TLS",
			noTLS,
			userPassword,
			ConnectOptions{SSLMode: "prefer"},
			false,
		),
		Entry("allow, which tries TLS after the refusal, to a server that needs TLS and the password",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{SSLMode: "allow"},
			true,
		),
		Entry("prefer to a server that needs TLS and the password",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{SSLMode: "prefer"},
			true,
		),
		Entry("require, with no check of the server certificate, to a server that needs TLS and the password",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{SSLMode: "require"},
			true,
		),
		Entry("verify-ca with the CA to a server that needs TLS and the password",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{
				SSLMode: "verify-ca",
				CAFile:  postgresqltest.TLSCAFile,
			},
			true,
		),
		Entry("verify-full with the CA to a server that needs TLS and the password",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{
				SSLMode: "verify-full",
				CAFile:  postgresqltest.TLSCAFile,
			},
			true,
		),
		Entry("the client certificate, with no password, to a server that needs a client certificate",
			postgresqltest.AuthCertificate,
			"",
			ConnectOptions{
				SSLMode:  "verify-full",
				CAFile:   postgresqltest.TLSCAFile,
				CertFile: clientCertFile,
				KeyFile:  clientKeyFile,
			},
			true,
		),
		Entry("the password and the client certificate to a server that needs both",
			postgresqltest.AuthSCRAMAndCertificate,
			userPassword,
			ConnectOptions{
				SSLMode:  "verify-full",
				CAFile:   postgresqltest.TLSCAFile,
				CertFile: clientCertFile,
				KeyFile:  clientKeyFile,
			},
			true,
		),
	)

	DescribeTable("refuses the connection that the server or the sslmode does not accept",
		func(ctx SpecContext, serverName, password string, options ConnectOptions, message string) {
			uri := userURI(servers[serverName], apiserverUser, password)
			_, err := Connect(ctx, uri, withLimits(inDir(dir, options), tlsTimeout))
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("require to a server with no TLS",
			noTLS,
			userPassword,
			ConnectOptions{SSLMode: "require"},
			"SSL is not enabled on the server",
		),
		Entry("disable to a server that needs TLS",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{SSLMode: "disable"},
			"no encryption",
		),
		Entry("a wrong password to a server that needs the password",
			postgresqltest.AuthSCRAM,
			wrongPassword,
			ConnectOptions{
				SSLMode: "verify-full",
				CAFile:  postgresqltest.TLSCAFile,
			},
			`password authentication failed for user "apiserver"`,
		),
		Entry("verify-full with no CA file, which leaves only the CAs of the system",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{SSLMode: "verify-full"},
			"certificate signed by unknown authority",
		),
		Entry("no client certificate to a server that needs a client certificate",
			postgresqltest.AuthCertificate,
			userPassword,
			ConnectOptions{
				SSLMode: "verify-full",
				CAFile:  postgresqltest.TLSCAFile,
			},
			"requires a valid client certificate",
		),
		Entry("no client certificate to a server that needs the password and a client certificate",
			postgresqltest.AuthSCRAMAndCertificate,
			userPassword,
			ConnectOptions{
				SSLMode: "verify-full",
				CAFile:  postgresqltest.TLSCAFile,
			},
			"requires a valid client certificate",
		),
		Entry("no password to a server that needs the password and a client certificate",
			postgresqltest.AuthSCRAMAndCertificate,
			"",
			ConnectOptions{
				SSLMode:  "verify-full",
				CAFile:   postgresqltest.TLSCAFile,
				CertFile: clientCertFile,
				KeyFile:  clientKeyFile,
			},
			`password authentication failed for user "apiserver"`,
		),
		Entry("a client certificate whose key file does not exist",
			postgresqltest.AuthCertificate,
			"",
			ConnectOptions{
				SSLMode:  "verify-full",
				CAFile:   postgresqltest.TLSCAFile,
				CertFile: clientCertFile,
				KeyFile:  "absent.key",
			},
			"absent.key",
		),
	)

	It("uses a schema that its user owns with no right on the database, and cannot make another schema",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			statements := []string{
				"CREATE ROLE " + pq.QuoteIdentifier(schemaOwner) + " LOGIN PASSWORD " + pq.QuoteLiteral(userPassword),
				"CREATE SCHEMA " + pq.QuoteIdentifier(schemaName) + " AUTHORIZATION " + pq.QuoteIdentifier(schemaOwner),
			}

			for _, statement := range statements {
				_, err := server.Admin().ExecContext(ctx, statement)
				Expect(err).NotTo(HaveOccurred())
			}

			ownerURI := userURI(server, schemaOwner, userPassword)
			ownerClient, err := Connect(ctx, ownerURI, clientOptions(server.SSLMode, tlsTimeout))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(ownerClient.Close()).To(Succeed()) })

			store, _ := newStore(ctx, ownerClient, schemaName)
			watcher := watchFrom(ctx, store, createPod(ctx, store, "a"))
			createPod(ctx, store, "b")
			Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", "b"))

			_, err = Open(ctx, ownerClient, server.NewSchema(), "pods", groupOptions(ownerClient))
			Expect(err).To(MatchError(ContainSubstring("permission denied for database")))
		},
	)

	It("checks only the CA with verify-ca, and also the host name with verify-full", func(ctx SpecContext) {
		uri, err := url.Parse(userURI(servers[postgresqltest.AuthSCRAM], apiserverUser, userPassword))
		Expect(err).NotTo(HaveOccurred())

		uri.Host = net.JoinHostPort("localhost", uri.Port())
		options := ConnectOptions{
			SSLMode: "verify-full",
			CAFile:  filepath.Join(dir, postgresqltest.TLSCAFile),
		}

		_, err = Connect(ctx, uri.String(), withLimits(options, tlsTimeout))
		Expect(err).To(MatchError(ContainSubstring("wanted to match localhost")))

		options.SSLMode = "verify-ca"
		caClient, err := Connect(ctx, uri.String(), withLimits(options, tlsTimeout))
		Expect(err).NotTo(HaveOccurred())
		Expect(caClient.Close()).To(Succeed())
	})

	DescribeTable("refuses a connection string that sets a parameter of the options",
		func(ctx SpecContext, connectionString, parameter string) {
			_, err := Connect(ctx, connectionString, clientOptions("verify-full", tlsTimeout))
			Expect(err).To(MatchError(ContainSubstring("the connection string sets " + parameter)))
		},
		Entry("sslmode in a URL", "postgres://apiserver@127.0.0.1/postgres?sslmode=disable", "sslmode"),
		Entry("sslrootcert in key=value pairs", "host=127.0.0.1 user=apiserver sslrootcert=/ca.crt", "sslrootcert"),
		Entry("sslcert in a URL", "postgresql://apiserver@127.0.0.1/postgres?sslcert=/tls.crt", "sslcert"),
		Entry("sslkey in key=value pairs", "host=127.0.0.1 sslkey='/tls.key'", "sslkey"),
		Entry("connect_timeout in a URL", "postgres://127.0.0.1/postgres?connect_timeout=3", "connect_timeout"),
		Entry(
			"idle_in_transaction_session_timeout in key=value pairs",
			"host=127.0.0.1 idle_in_transaction_session_timeout=5000",
			"idle_in_transaction_session_timeout",
		),
		Entry(
			"target_session_attrs in a URL",
			"postgres://127.0.0.1/postgres?target_session_attrs=any",
			"target_session_attrs",
		),
	)

	DescribeTable("refuses options with no valid TLS",
		func(ctx SpecContext, options ConnectOptions, message string) {
			uri := userURI(servers[postgresqltest.AuthSCRAM], apiserverUser, userPassword)
			_, err := Connect(ctx, uri, withLimits(options, tlsTimeout))
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("an unknown sslmode", ConnectOptions{SSLMode: "verify"}, `the sslmode "verify" is not one of`),
		Entry("no sslmode", ConnectOptions{}, `the sslmode "" is not one of`),
		Entry(
			"a client certificate with no key file",
			ConnectOptions{
				SSLMode:  "verify-full",
				CertFile: "/tls.crt",
			},
			"a client certificate and its key file need each other",
		),
		Entry(
			"a CA file with the sslmode disable",
			ConnectOptions{
				SSLMode: "disable",
				CAFile:  "/ca.crt",
			},
			"the sslmode disable uses no TLS file",
		),
	)
})
