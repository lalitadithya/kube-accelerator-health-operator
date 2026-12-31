package grouplock

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/valkey-io/valkey-go"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/grouplock/valkeytest"
)

// The waits of an Eventually of the specs.
const (
	// eventuallyTimeout is the longest wait of an Eventually.
	eventuallyTimeout = 30 * time.Second

	// pollingInterval is the time between two tries of an Eventually.
	pollingInterval = 10 * time.Millisecond
)

var (
	// server is the Valkey of the suite.
	server *valkeytest.Server

	// databases counts the databases of newDatabase.
	databases atomic.Int64
)

// TestGroupLock runs the specs of the locks of the groups on a container of Valkey.
func TestGroupLock(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Group Lock Suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(eventuallyTimeout)
	SetDefaultEventuallyPollingInterval(pollingInterval)

	var err error

	server, err = valkeytest.Start(ctx, valkeytest.Options{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)
})

// newDatabase returns the name of a new database: each spec has its own keys.
func newDatabase() string {
	return "spec-" + strconv.FormatInt(databases.Add(1), 10)
}

// passwordFile writes password and a newline to a new file of the spec, as a key of a Secret, and returns its path.
func passwordFile(password string) string {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "password")
	Expect(os.WriteFile(path, []byte(password+"\n"), 0o600)).To(Succeed())

	return path
}

// newClient returns a client of the Valkey of the suite with the TTL, until the spec ends.
func newClient(ttl time.Duration) *Client {
	GinkgoHelper()

	return clientOf(Options{
		Address:      server.Address,
		PasswordFile: passwordFile(server.Password),
		TTL:          ttl,
	})
}

// clientOf returns a client with options, until the spec ends.
func clientOf(options Options) *Client {
	GinkgoHelper()

	client, err := NewClient(options)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(client.Close)

	return client
}

// acquire takes the lock, and fails the spec with no hold.
func acquire(ctx context.Context, lock *Lock) *Hold {
	GinkgoHelper()

	hold, err := lock.Acquire(ctx)
	Expect(err).NotTo(HaveOccurred())
	Expect(hold).NotTo(BeNil(), "no hold: Valkey did not answer")

	return hold
}

// holderOf returns the token of the holder of the lock in Valkey, or an empty token for a free lock.
func holderOf(ctx context.Context, lock *Lock) string {
	GinkgoHelper()

	valkeyClient := server.Client()

	token, err := valkeyClient.Do(ctx, valkeyClient.B().Get().Key(lock.key).Build()).ToString()
	if valkey.IsValkeyNil(err) {
		return ""
	}

	Expect(err).NotTo(HaveOccurred())

	return token
}
