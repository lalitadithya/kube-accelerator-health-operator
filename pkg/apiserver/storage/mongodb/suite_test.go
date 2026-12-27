package mongodb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/mongo"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/conformance"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/grouplock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/grouplock/valkeytest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// clientTimeout is the timeout of the clients of the specs, as the default of --mongodb-timeout.
const clientTimeout = 10 * time.Second

// groupOptions are the options of the committers of the specs: the default caps, and the timeout of the clients.
var groupOptions = groupcommit.Options{
	MaxWrites: groupcommit.DefaultMaxWrites,
	MaxBytes:  groupcommit.DefaultMaxBytes,
	Timeout:   clientTimeout,
}

// The waits of an Eventually of the specs.
const (
	// eventuallyTimeout is the longest wait of an Eventually, also with a context, which has no default timeout.
	eventuallyTimeout = 30 * time.Second
	// pollingInterval is the time between two tries of an Eventually: the default interval of Eventually.
	pollingInterval = 10 * time.Millisecond
)

var (
	// suite is the *testing.T of the suite: each conformance spec of k8s.io/apiserver runs as a subtest of it.
	suite *testing.T

	// server is the replica set of the suite.
	server *mongodbtest.Server

	// client is the client of the drivers of the specs.
	client *mongo.Client

	// valkeyServer is the Valkey of the locks of the specs.
	valkeyServer *valkeytest.Server

	// lockClient takes the locks of the conformance specs with the lock, in valkeyServer.
	lockClient *grouplock.Client
)

// lockTTL is the TTL of the locks of the specs.
const lockTTL = time.Second

// TestMongoDB runs the specs of the MongoDB driver, with no API server.
func TestMongoDB(t *testing.T) {
	suite = t

	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server MongoDB Storage Suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(eventuallyTimeout)
	SetDefaultEventuallyPollingInterval(pollingInterval)

	var err error

	server, err = mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)

	if server.Container() != "" {
		AddReportEntry("MongoDB container", server.Container())
	}

	client = connect(ctx)

	valkeyServer, err = valkeytest.Start(ctx, valkeytest.Options{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(valkeyServer.Stop)

	lockClient = newLockClient(valkeyServer, lockTTL)
})

// newLockClient returns a client of the locks in the Valkey of valkeyServer with the TTL, until the suite or spec ends.
func newLockClient(valkeyServer *valkeytest.Server, ttl time.Duration) *grouplock.Client {
	GinkgoHelper()

	passwordFile := filepath.Join(GinkgoT().TempDir(), "valkey-password")
	Expect(os.WriteFile(passwordFile, []byte(valkeyServer.Password), 0o600)).To(Succeed())

	newClient, err := grouplock.NewClient(grouplock.Options{
		Address:      valkeyServer.Address,
		PasswordFile: passwordFile,
		TTL:          ttl,
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(newClient.Close)

	return newClient
}

// connect returns a new client of the server of the suite, and disconnects it at the end of the spec or the suite.
func connect(ctx context.Context) *mongo.Client {
	GinkgoHelper()

	newClient, err := Connect(ctx, server.URI, clientTimeout)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(Disconnect(newClient)).To(Succeed()) })

	return newClient
}

// openDriver opens the driver of the resource pods in a new database, and closes it at the end of the test.
func openDriver(t conformance.T) mvcc.Driver {
	t.Helper()

	driver, err := Open(context.Background(), client, server.NewDatabase(), "pods", groupOptions, nil)
	if err != nil {
		t.Fatalf("failed to open the driver: %v", err)
	}

	t.Cleanup(func() {
		if err := driver.Close(); err != nil {
			t.Fatalf("failed to close the driver: %v", err)
		}
	})

	return driver
}

var _ = Describe("The MongoDB driver", func() {
	conformance.Describe(conformance.Options{
		Suite:     func() *testing.T { return suite },
		NewDriver: openDriver,
	})
})

// openLockedDriver opens the driver of pods in a new database with the lock of lockClient, until the test ends.
func openLockedDriver(t conformance.T) mvcc.Driver {
	t.Helper()

	driver, err := Open(context.Background(), client, server.NewDatabase(), "pods", groupOptions, lockClient)
	if err != nil {
		t.Fatalf("failed to open the driver: %v", err)
	}

	t.Cleanup(func() {
		if err := driver.Close(); err != nil {
			t.Fatalf("failed to close the driver: %v", err)
		}
	})

	return driver
}

var _ = Describe("The MongoDB driver in the conformance specs with the lock of the groups", func() {
	conformance.Describe(conformance.Options{
		Suite:     func() *testing.T { return suite },
		Name:      "group-lock",
		NewDriver: openLockedDriver,
	})
})

var _ = Describe("The MongoDB driver under the watch cache of the apiserver", func() {
	conformance.Describe(conformance.Options{
		Suite:     func() *testing.T { return suite },
		Name:      "cacher-apiserver",
		NewDriver: openDriver,
		Cacher:    true,
	})
})

// The example types of k8s.io/apiserver, as in the conformance tests.
var (
	// scheme has the example types.
	scheme = runtime.NewScheme()

	// codec encodes the example types in the version v1.
	codec = serializer.NewCodecFactory(scheme).LegacyCodec(examplev1.SchemeGroupVersion)
)

// init adds the example types to scheme.
func init() {
	metav1.AddToGroupVersion(scheme, metav1.SchemeGroupVersion)
	utilruntime.Must(example.AddToScheme(scheme))
	utilruntime.Must(examplev1.AddToScheme(scheme))
}

// newStore returns a store of the example Pods on a new driver of mongoClient in database, until the end of the spec.
func newStore(ctx context.Context, mongoClient *mongo.Client, database string) (*mvcc.Store, *Driver) {
	GinkgoHelper()

	return newLockedStore(ctx, mongoClient, database, nil)
}

// newLockedStore returns a store as newStore does, whose driver takes the lock of groupLock, or none for nil.
func newLockedStore(
	ctx context.Context,
	mongoClient *mongo.Client,
	database string,
	groupLock *grouplock.Client,
) (*mvcc.Store, *Driver) {
	GinkgoHelper()

	driver, err := Open(ctx, mongoClient, database, "pods", groupOptions, groupLock)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	store, err := mvcc.New(driver, mvcc.Config{
		Codec:          codec,
		ResourcePrefix: "/pods/",
		GroupResource:  schema.GroupResource{Resource: "pods"},
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(store.Close)

	return store, driver
}

// createPod creates the Pod ns/name in the store, and returns its revision.
func createPod(ctx context.Context, store *mvcc.Store, name string) int64 {
	GinkgoHelper()

	in := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}}
	out := &example.Pod{}
	Expect(store.Create(ctx, "/pods/ns/"+name, in, out, 0)).To(Succeed())

	return revisionOf(out.ResourceVersion)
}

// revisionOf returns the revision of a resourceVersion, and fails the spec when it is not a number.
func revisionOf(resourceVersion string) int64 {
	GinkgoHelper()

	var revision int64

	_, err := fmt.Sscan(resourceVersion, &revision)
	Expect(err).NotTo(HaveOccurred())

	return revision
}
