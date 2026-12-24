package mongodb

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
)

// The files of the client certificate of the apiserver, beside the files of mongodbtest.Options.TLSDir.
const (
	// clientCertFile is the client certificate of the apiserver.
	clientCertFile = "client.crt"
	// clientKeyFile is the key of the client certificate of the apiserver.
	clientKeyFile = "client.key"
)

// tlsTimeout is the timeout of a client of the TLS specs: a refused certificate fails at the end of the timeout.
const tlsTimeout = 5 * time.Second

// issuer is a CA that signs the certificates of the TLS specs.
type issuer struct {
	// certificate is the certificate of the CA.
	certificate *x509.Certificate
	// key is the key of the CA.
	key *ecdsa.PrivateKey
}

// newIssuer returns a new CA, and writes its certificate to the file mongodbtest.TLSCAFile of dir.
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

	writePEM(filepath.Join(dir, mongodbtest.TLSCAFile), pemBlock("CERTIFICATE", der))

	return &issuer{certificate: certificate, key: key}
}

// issue returns the PEM certificate and the PEM key of a certificate of subject that the CA signs, with usages.
func (c *issuer) issue(serial int64, subject pkix.Name, usages ...x509.ExtKeyUsage) ([]byte, []byte) {
	GinkgoHelper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())

	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      subject,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, c.certificate, &key.PublicKey, c.key)
	Expect(err).NotTo(HaveOccurred())

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	Expect(err).NotTo(HaveOccurred())

	return pemBlock("CERTIFICATE", der), pemBlock("PRIVATE KEY", keyDER)
}

// pemBlock returns der as a PEM block of the type.
func pemBlock(blockType string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
}

// writePEM writes the PEM blocks to file, which the user of mongod in the container can read.
func writePEM(file string, blocks ...[]byte) {
	GinkgoHelper()

	var data []byte
	for _, block := range blocks {
		data = append(data, block...)
	}

	Expect(os.WriteFile(file, data, 0o644)).To(Succeed())
}

var _ = Describe("A client with the TLS files of the apiserver", Ordered, func() {
	var (
		dir     string
		address string
		user    string
	)

	BeforeAll(func(ctx SpecContext) {
		dir = GinkgoT().TempDir()
		Expect(os.Chmod(dir, 0o755)).To(Succeed())

		ca := newIssuer(dir)

		serverSubject := pkix.Name{CommonName: "localhost", Organization: []string{"server"}}
		serverCert, serverKey := ca.issue(2, serverSubject, x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
		writePEM(filepath.Join(dir, mongodbtest.TLSServerFile), serverCert, serverKey)

		adminSubject := pkix.Name{CommonName: "admin", Organization: []string{"tests"}}
		adminCert, adminKey := ca.issue(3, adminSubject, x509.ExtKeyUsageClientAuth)
		writePEM(filepath.Join(dir, mongodbtest.TLSClientFile), adminCert, adminKey)

		clientSubject := pkix.Name{CommonName: "apiserver", Organization: []string{"tests"}}
		clientCert, clientKey := ca.issue(4, clientSubject, x509.ExtKeyUsageClientAuth)
		writePEM(filepath.Join(dir, clientCertFile), clientCert)
		writePEM(filepath.Join(dir, clientKeyFile), clientKey)

		user = clientSubject.String()

		tlsServer, err := mongodbtest.Start(ctx, mongodbtest.Options{TLSDir: dir})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(tlsServer.Stop)

		parsed, err := url.Parse(tlsServer.URI)
		Expect(err).NotTo(HaveOccurred())

		address = parsed.Host

		createUser := bson.D{{Key: "createUser", Value: user}, {Key: "roles", Value: bson.A{}}}

		err = tlsServer.Admin().
			Database(authSourceX509).
			RunCommand(ctx, createUser).
			Err()
		Expect(err).NotTo(HaveOccurred())
	})

	It("checks the server with the CA file, and authenticates with the client certificate in $external",
		func(ctx SpecContext) {
			config, err := NewTLSConfig(
				ctx,
				filepath.Join(dir, mongodbtest.TLSCAFile),
				filepath.Join(dir, clientCertFile),
				filepath.Join(dir, clientKeyFile),
			)
			Expect(err).NotTo(HaveOccurred())

			tlsClient, err := Connect(ctx, "mongodb://"+address+"/?directConnection=true", tlsTimeout, WithTLS(config))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(Disconnect(tlsClient)).To(Succeed()) })

			var status struct {
				AuthInfo struct {
					AuthenticatedUsers []struct {
						User string `bson:"user"`
						DB   string `bson:"db"`
					} `bson:"authenticatedUsers"`
				} `bson:"authInfo"`
			}

			err = tlsClient.Database("admin").
				RunCommand(ctx, bson.D{{Key: "connectionStatus", Value: 1}}).
				Decode(&status)
			Expect(err).NotTo(HaveOccurred())
			Expect(status.AuthInfo.AuthenticatedUsers).To(ConsistOf(And(
				HaveField("User", user),
				HaveField("DB", authSourceX509),
			)))
		})

	It("refuses the server certificate with no CA file, which leaves only the CAs of the system", func(ctx SpecContext) {
		config, err := NewTLSConfig(ctx, "", filepath.Join(dir, clientCertFile), filepath.Join(dir, clientKeyFile))
		Expect(err).NotTo(HaveOccurred())

		_, err = Connect(ctx, "mongodb://"+address+"/?directConnection=true", tlsTimeout, WithTLS(config))
		Expect(err).To(MatchError(ContainSubstring("certificate signed by unknown authority")))
	})

	It("refuses a connection string with a user beside a client certificate", func(ctx SpecContext) {
		config := &tls.Config{
			MinVersion: tls.VersionTLS12,
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return &tls.Certificate{}, nil
			},
		}
		uri := "mongodb://user:password@" + address + "/?directConnection=true"

		_, err := Connect(ctx, uri, tlsTimeout, WithTLS(config))
		Expect(err).To(MatchError(ContainSubstring("the connection string has a user")))
	})

	It("stops at a client certificate with no key", func(ctx SpecContext) {
		_, err := NewTLSConfig(
			ctx,
			filepath.Join(dir, mongodbtest.TLSCAFile),
			filepath.Join(dir, clientCertFile),
			filepath.Join(dir, "absent.key"),
		)
		Expect(err).To(MatchError(ContainSubstring("failed to load the client certificate")))
	})
})
