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
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/postgresql/postgresqltest"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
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

// tlsTimeout is the timeout of a client of the TLS specs.
const tlsTimeout = 5 * time.Second

// issuer is a CA that signs the certificates of the TLS specs.
type issuer struct {
	// certificate is the certificate of the CA.
	certificate *x509.Certificate

	// key is the key of the CA.
	key *ecdsa.PrivateKey
}

// newIssuer returns a new CA, and writes its certificate to the file sharedtypes.ContainerTLSCAFile of dir.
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

	writePEM(filepath.Join(dir, sharedtypes.ContainerTLSCAFile), pemBlock("CERTIFICATE", der))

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
			filepath.Join(dir, sharedtypes.ContainerTLSCertFile),
			filepath.Join(dir, sharedtypes.ContainerTLSKeyFile),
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

		servers = map[string]*postgresqltest.Server{}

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

			store, _ := newHistory(ctx, authClient, server.NewSchema())
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)
			name, _ := createReport(ctx, store, time.Now())
			Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", name))
		},
		Entry("verify-full with the CA to a server that needs TLS and the password",
			postgresqltest.AuthSCRAM,
			userPassword,
			ConnectOptions{
				SSLMode: "verify-full",
				CAFile:  sharedtypes.ContainerTLSCAFile,
			},
			true,
		),
		Entry("the client certificate, with no password, to a server that needs a client certificate",
			postgresqltest.AuthCertificate,
			"",
			ConnectOptions{
				SSLMode:  "verify-full",
				CAFile:   sharedtypes.ContainerTLSCAFile,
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
				CAFile:   sharedtypes.ContainerTLSCAFile,
				CertFile: clientCertFile,
				KeyFile:  clientKeyFile,
			},
			true,
		),
	)

	It("refuses a wrong password to a server that needs the password", func(ctx SpecContext) {
		uri := userURI(servers[postgresqltest.AuthSCRAM], apiserverUser, wrongPassword)
		options := ConnectOptions{
			SSLMode: "verify-full",
			CAFile:  sharedtypes.ContainerTLSCAFile,
		}

		_, err := Connect(ctx, uri, withLimits(inDir(dir, options), tlsTimeout))
		Expect(err).To(MatchError(ContainSubstring(`password authentication failed for user "apiserver"`)))
	})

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

			store, _ := newHistory(ctx, ownerClient, schemaName)
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)
			name, _ := createReport(ctx, store, time.Now())
			Expect(nextEvent(watcher).Object).To(HaveField("ObjectMeta.Name", name))

			_, err = tryOpenHistory(ctx, ownerClient, server.NewSchema(), clock.RealClock{})
			Expect(err).To(MatchError(ContainSubstring("permission denied for database")))
		},
	)

	DescribeTable("refuses a connection string that sets a parameter of the options",
		func(ctx SpecContext, connectionString, parameter string) {
			_, err := Connect(ctx, connectionString, clientOptions("verify-full", tlsTimeout))
			Expect(err).To(MatchError(ContainSubstring("the connection string sets " + parameter)))
		},
		Entry("sslmode in a URL", "postgres://apiserver@127.0.0.1/postgres?sslmode=disable", "sslmode"),
		Entry(
			"idle_in_transaction_session_timeout in key=value pairs",
			"host=127.0.0.1 idle_in_transaction_session_timeout=5000",
			"idle_in_transaction_session_timeout",
		),
	)

})
