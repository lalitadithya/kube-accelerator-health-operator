package grouplock

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/grouplock/valkeytest"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// issuer is a CA that signs the certificates of the TLS spec.
type issuer struct {
	// certificate is the certificate of the CA.
	certificate *x509.Certificate

	// key is the key of the CA.
	key *ecdsa.PrivateKey

	// der is the certificate of the CA in DER.
	der []byte
}

// newIssuer returns a new CA.
func newIssuer() *issuer {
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

	return &issuer{certificate: certificate, key: key, der: der}
}

// writeCA writes the certificate of the CA to file.
func (c *issuer) writeCA(file string) {
	GinkgoHelper()

	writePEM(file, pemBlock("CERTIFICATE", c.der))
}

// writeServer writes a server certificate for 127.0.0.1 that the CA signs, and its key, to the files of dir.
func (c *issuer) writeServer(dir string) {
	GinkgoHelper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())

	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "valkey"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, c.certificate, &key.PublicKey, c.key)
	Expect(err).NotTo(HaveOccurred())

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	Expect(err).NotTo(HaveOccurred())

	writePEM(filepath.Join(dir, sharedtypes.ContainerTLSCertFile), pemBlock("CERTIFICATE", der))
	writePEM(filepath.Join(dir, sharedtypes.ContainerTLSKeyFile), pemBlock("PRIVATE KEY", keyDER))
}

// pemBlock returns der as a PEM block of the type.
func pemBlock(blockType string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
}

// writePEM writes the PEM block to file, which the user of Valkey in the container can read.
func writePEM(file string, block []byte) {
	GinkgoHelper()

	Expect(os.WriteFile(file, block, 0o644)).To(Succeed())
}

var _ = Describe("The lock of the groups with TLS to Valkey", func() {
	It("takes the lock over TLS with the CA of the certificate of Valkey, and fails to connect with another CA",
		func(ctx SpecContext) {
			dir := GinkgoT().TempDir()
			Expect(os.Chmod(dir, 0o755)).To(Succeed())

			ca := newIssuer()
			ca.writeCA(filepath.Join(dir, sharedtypes.ContainerTLSCAFile))
			ca.writeServer(dir)

			tlsServer := startServer(ctx, valkeytest.Options{TLSDir: dir})
			trusted := clientOf(Options{
				Address:      tlsServer.Address,
				PasswordFile: passwordFile(tlsServer.Password),
				CAFile:       filepath.Join(dir, sharedtypes.ContainerTLSCAFile),
				TTL:          time.Second,
			}).Lock(newDatabase(), "pods")

			acquire(ctx, trusted).Release(ctx)

			otherCA := filepath.Join(GinkgoT().TempDir(), "other-ca.crt")
			newIssuer().writeCA(otherCA)

			_, err := NewClient(Options{
				Address:      tlsServer.Address,
				PasswordFile: passwordFile(tlsServer.Password),
				CAFile:       otherCA,
				TTL:          time.Second,
			})
			Expect(err).To(MatchError(And(
				ContainSubstring("failed to connect to Valkey"),
				ContainSubstring("certificate"),
			)), "the client does not trust the certificate of Valkey")
		})
})
